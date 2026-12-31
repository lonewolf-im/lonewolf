// SPDX-License-Identifier: Apache-2.0

use std::cell::Cell;
use std::error::Error;
use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use compio::runtime::Runtime;
use futures_channel::oneshot;
use lonewolf_auth::scram::{SCRAM_POLICY_ITERATIONS, ScramCredentials, ScramIterations};
use lonewolf_storage::account::{AccountKey, AccountReads, AccountWrites, NewAccount};
use lonewolf_storage::metrics::ReadSnapshot;
use lonewolf_storage::{RedbStorage, Storage, WriteTransaction};
use lonewolf_util::arena::{Arena, ArenaConfig};
use lonewolf_xmpp::jid::Jid;
use prometheus_client::encoding::text::encode;
use prometheus_client::metrics::histogram::Histogram;
use prometheus_client::registry::Registry;

use super::{Order, Ticket, TicketKind};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

fn account(value: &str) -> TestResult<AccountKey> {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let jid = Jid::parse_in(value, &mut arena)?;
    Ok(AccountKey::try_from(jid.resolve(&arena)?)?)
}

fn admit(order: &Arc<Order>, accounts: &[&AccountKey]) -> Ticket {
    order.admit(
        accounts.iter().map(|account| (*account).clone()).collect(),
        TicketKind::Accounts,
    )
}

fn block_on<F: Future>(future: F) -> TestResult<F::Output> {
    Ok(Runtime::new()?.block_on(future))
}

fn poll_once<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(Waker::noop()))
}

fn is_ready(ticket: &mut Ticket) -> bool {
    poll_once(pin!(ticket.turn())).is_ready()
}

fn assert_count(histogram: &Histogram, count: u64) -> TestResult {
    let mut registry = Registry::default();
    registry.register("duration", "Test duration.", histogram.clone());
    let mut output = String::new();
    encode(&mut output, &registry)?;
    let expected = format!("duration_count {count}");
    assert!(output.lines().any(|line| line == expected), "{output}");
    Ok(())
}

#[test]
fn tickets_for_one_account_turn_in_admission_order() -> TestResult {
    let order = Order::new();
    let alice = account("alice@example.com")?;
    let mut first = admit(&order, &[&alice]);
    let mut second = admit(&order, &[&alice]);
    assert!(is_ready(&mut first));
    assert!(!is_ready(&mut second));
    drop(first);
    assert!(is_ready(&mut second));
    Ok(())
}

#[test]
fn tickets_for_different_accounts_do_not_wait_for_each_other() -> TestResult {
    let order = Order::new();
    let alice = account("alice@example.com")?;
    let bob = account("bob@example.com")?;
    let _alice_only = admit(&order, &[&alice]);
    let mut bob_only = admit(&order, &[&bob]);
    assert!(is_ready(&mut bob_only));
    Ok(())
}

#[test]
fn a_ticket_waits_for_every_account_it_names() -> TestResult {
    let order = Order::new();
    let alice = account("alice@example.com")?;
    let bob = account("bob@example.com")?;
    let alice_only = admit(&order, &[&alice]);
    let bob_only = admit(&order, &[&bob]);
    let mut both = admit(&order, &[&alice, &bob]);
    assert!(!is_ready(&mut both));
    drop(alice_only);
    assert!(!is_ready(&mut both));
    drop(bob_only);
    assert!(is_ready(&mut both));
    Ok(())
}

#[test]
fn a_later_ticket_does_not_overtake_a_waiting_one() -> TestResult {
    let order = Order::new();
    let alice = account("alice@example.com")?;
    let bob = account("bob@example.com")?;
    let first = admit(&order, &[&alice]);
    let mut second = admit(&order, &[&alice, &bob]);
    let mut third = admit(&order, &[&bob]);
    assert!(
        !is_ready(&mut third),
        "bob's line starts behind the waiting ticket"
    );
    drop(first);
    assert!(is_ready(&mut second));
    assert!(!is_ready(&mut third));
    drop(second);
    assert!(is_ready(&mut third));
    Ok(())
}

#[test]
fn a_ticket_without_accounts_turns_immediately() -> TestResult {
    let order = Order::new();
    let alice = account("alice@example.com")?;
    let _held = admit(&order, &[&alice]);
    let mut free = admit(&order, &[]);
    assert!(is_ready(&mut free));
    Ok(())
}

#[test]
fn dropping_a_waiting_ticket_gives_its_place_to_the_next() -> TestResult {
    let order = Order::new();
    let alice = account("alice@example.com")?;
    let first = admit(&order, &[&alice]);
    let second = admit(&order, &[&alice]);
    let mut third = admit(&order, &[&alice]);
    drop(second);
    assert!(!is_ready(&mut third));
    drop(first);
    assert!(is_ready(&mut third));
    Ok(())
}

#[test]
fn domain_block_scope_preserves_order_for_pending_directed_grants() -> TestResult {
    let order = Order::new();
    let owner = account("alice@example.com")?;
    let target = account("bob@example.com")?;
    let unrelated = account("carol@example.com")?;
    let full = "bob@example.com/Desk/second";
    let ((), mut grant) = block_on(order.fix_directed_grant(
        owner.clone(),
        target.clone(),
        Some(full.into()),
        async { Ok::<_, &str>(()) },
    ))??;
    let mut block = block_on(order.fix_block(
        &owner,
        vec![owner.clone()],
        async { Ok::<_, &str>(()) },
        async |pending, accounts| {
            assert_eq!(pending.len(), 1);
            assert_eq!(pending[0].account, target);
            assert_eq!(pending[0].full.as_deref(), Some(full));
            accounts.extend(pending.into_iter().map(|grant| grant.account));
        },
    ))??;
    let mut overlapping = admit(&order, &[&target]);
    let mut free = admit(&order, &[&unrelated]);
    let ((), mut global) = block_on(order.fix_all(async { Ok::<_, &str>(()) }))??;
    let mut after_global = admit(&order, &[&unrelated]);
    assert!(is_ready(&mut grant));
    assert!(!is_ready(&mut block));
    assert!(is_ready(&mut free));
    drop(grant);
    assert!(is_ready(&mut block));
    assert!(!is_ready(&mut overlapping));
    assert!(!is_ready(&mut global));
    drop(free);
    assert!(!is_ready(&mut after_global));
    drop(block);
    assert!(is_ready(&mut overlapping));
    assert!(!is_ready(&mut global));
    drop(overlapping);
    assert!(is_ready(&mut global));
    assert!(!is_ready(&mut after_global));
    drop(global);
    assert!(is_ready(&mut after_global));
    Ok(())
}

#[test]
fn a_dropped_turn_keeps_the_place() -> TestResult {
    let order = Order::new();
    let alice = account("alice@example.com")?;
    let first = admit(&order, &[&alice]);
    let mut second = admit(&order, &[&alice]);
    let mut third = admit(&order, &[&alice]);
    assert!(!is_ready(&mut second));
    drop(first);
    assert!(is_ready(&mut second));
    assert!(!is_ready(&mut third));
    drop(second);
    assert!(is_ready(&mut third));
    Ok(())
}

#[test]
fn released_tickets_leave_no_lines_behind() -> TestResult {
    let order = Order::new();
    let alice = account("alice@example.com")?;
    let bob = account("bob@example.com")?;
    let first = admit(&order, &[&alice, &bob]);
    let second = admit(&order, &[&alice]);
    drop(first);
    drop(second);
    let lines = order.lines.lock();
    assert!(lines.queues.is_empty());
    assert!(lines.waiting.is_empty());
    Ok(())
}

#[test]
fn a_view_that_cannot_be_fixed_takes_no_ticket() -> TestResult {
    let order = Order::new();
    let alice = account("alice@example.com")?;
    let failed = block_on(order.fix(vec![alice.clone()], async { Err::<(), &str>("no view") }))?;
    assert!(matches!(failed, Err("no view")));
    {
        let lines = order.lines.lock();
        assert!(lines.queues.is_empty());
        assert!(lines.waiting.is_empty());
    }
    let (value, mut ticket) = block_on(order.fix(vec![alice], async { Ok::<_, &str>(7) }))??;
    assert_eq!(value, 7);
    assert!(is_ready(&mut ticket));
    Ok(())
}

#[test]
fn tickets_follow_the_order_in_which_views_are_fixed() -> TestResult {
    let order = Order::new();
    let alice = account("alice@example.com")?;
    let (release, gate) = oneshot::channel::<()>();
    let mut slow = pin!(order.fix(vec![alice.clone()], async {
        gate.await.map_err(|_| "gate dropped")
    }));
    let mut fast = pin!(order.fix(vec![alice], async { Ok::<(), &str>(()) }));
    assert!(poll_once(slow.as_mut()).is_pending());
    assert!(
        poll_once(fast.as_mut()).is_pending(),
        "a view fixes only once the earlier one has its ticket"
    );
    release.send(()).map_err(|_| "gate closed")?;
    let ((), mut slow_ticket) = block_on(slow)??;
    let ((), mut fast_ticket) = block_on(fast)??;
    assert!(is_ready(&mut slow_ticket));
    assert!(!is_ready(&mut fast_ticket));
    drop(slow_ticket);
    assert!(is_ready(&mut fast_ticket));
    Ok(())
}

#[test]
fn a_block_stored_while_a_view_opens_waits_for_that_view() -> TestResult {
    let order = Order::new();
    let sender = account("alice@example.com")?;
    let owner = account("bob@example.com")?;
    let (release, gate) = oneshot::channel::<()>();
    let gate = Cell::new(Some(gate));
    let mut read = pin!(order.read(vec![sender, owner.clone()], async || {
        gate.take()
            .ok_or("the view opened twice")?
            .await
            .map_err(|_| "gate dropped")
    }));
    assert!(poll_once(read.as_mut()).is_pending());
    let mut block = block_on(order.fix_block(
        &owner,
        vec![owner.clone()],
        async { Ok::<_, &str>(()) },
        async |_, _| {},
    ))??;
    release.send(()).map_err(|()| "gate closed")?;
    let ((), mut stanza) = block_on(read)??;
    assert!(
        !is_ready(&mut block),
        "the block was confirmed before a stanza that did not know it"
    );
    assert!(is_ready(&mut stanza));
    drop(stanza);
    assert!(is_ready(&mut block));
    Ok(())
}

#[test]
fn views_and_plain_tickets_do_not_wait_for_a_change_that_is_being_stored() -> TestResult {
    let order = Order::new();
    let alice = account("alice@example.com")?;
    let (release, gate) = oneshot::channel::<()>();
    let mut change = pin!(order.fix(vec![alice.clone()], gate));
    assert!(poll_once(change.as_mut()).is_pending());
    let read = pin!(order.read(vec![alice.clone()], async || Ok::<_, &str>(7)));
    let Poll::Ready(Ok((7, mut stanza))) = poll_once(read) else {
        return Err("the view waited for the change".into());
    };
    let mut plain = order.ticket(vec![alice]);
    release.send(()).map_err(|()| "gate closed")?;
    let ((), mut change) = block_on(change)??;
    assert!(is_ready(&mut stanza));
    assert!(!is_ready(&mut plain));
    drop(stanza);
    assert!(is_ready(&mut plain));
    assert!(!is_ready(&mut change));
    drop(plain);
    assert!(is_ready(&mut change));
    Ok(())
}

#[test]
fn a_view_of_an_account_in_deletion_is_ordered_after_the_deletion() -> TestResult {
    let order = Order::new();
    let sender = account("alice@example.com")?;
    let deleted = account("bob@example.com")?;
    let mark = order.mark_deletion(&deleted);
    let (release, gate) = oneshot::channel::<()>();
    let mut deletion = pin!(order.fix_all(gate));
    assert!(poll_once(deletion.as_mut()).is_pending());
    let opened = Cell::new(0);
    let open = async || {
        opened.set(opened.get() + 1);
        Ok::<_, &str>(opened.get())
    };
    let mut read = pin!(order.read(vec![sender.clone(), deleted.clone()], open));
    assert!(poll_once(read.as_mut()).is_pending());
    assert!(
        order.lines.lock().waiting.is_empty(),
        "a view that waits for the lock keeps its place"
    );
    assert!(poll_once(pin!(order.read(vec![sender], open))).is_ready());
    release.send(()).map_err(|()| "gate closed")?;
    let ((), mut deletion) = block_on(deletion)??;
    let (view, mut stanza) = block_on(read)??;
    assert_eq!(view, 3, "the view from before the deletion was kept");
    assert!(is_ready(&mut deletion));
    assert!(!is_ready(&mut stanza));
    drop(deletion);
    assert!(is_ready(&mut stanza));

    drop(mark);
    let (_release, gate) = oneshot::channel::<()>();
    let mut change = pin!(order.fix(Vec::new(), gate));
    assert!(poll_once(change.as_mut()).is_pending());
    assert!(poll_once(pin!(order.read(vec![deleted], open))).is_ready());
    Ok(())
}

#[test]
fn a_view_that_opens_while_a_deletion_starts_opens_again() -> TestResult {
    let order = Order::new();
    let deleted = account("bob@example.com")?;
    let mark = Cell::new(None);
    let opened = Cell::new(0);
    let read = order.read(vec![deleted.clone()], async || {
        opened.set(opened.get() + 1);
        mark.set(Some(order.mark_deletion(&deleted)));
        Ok::<_, &str>(opened.get())
    });
    let (view, _ticket) = block_on(read)??;
    assert_eq!(view, 2);
    Ok(())
}

#[test]
fn global_ticket_waits_for_prior_work_and_blocks_later_accounts() -> TestResult {
    let order = Order::new();
    let alice = account("alice@example.com")?;
    let bob = account("bob@example.com")?;
    let older = admit(&order, &[&alice]);
    let mut barrier = order.admit(Vec::new(), TicketKind::Global);
    let mut related = admit(&order, &[&alice]);
    let mut unrelated = admit(&order, &[&bob]);
    let mut empty = admit(&order, &[]);
    assert!(!is_ready(&mut barrier));
    for ticket in [&mut related, &mut unrelated, &mut empty] {
        assert!(!is_ready(ticket));
    }
    drop(older);
    assert!(is_ready(&mut barrier));
    assert!(!is_ready(&mut unrelated));
    drop(barrier);
    for ticket in [&mut related, &mut unrelated, &mut empty] {
        assert!(is_ready(ticket));
    }
    Ok(())
}

#[test]
fn dropped_waiting_global_ticket_releases_successors_and_failed_fix_admits_nothing() -> TestResult {
    let order = Order::new();
    let alice = account("alice@example.com")?;
    let older = admit(&order, &[&alice]);
    let barrier = order.admit(Vec::new(), TicketKind::Global);
    let mut unrelated = admit(&order, &[]);
    assert!(!is_ready(&mut unrelated));
    drop(barrier);
    assert!(is_ready(&mut unrelated));
    assert!(block_on(order.fix_all(async { Err::<(), _>("failed") }))?.is_err());
    assert_eq!(order.lines.lock().waiting.len(), 2);
    drop(older);
    Ok(())
}

#[test]
fn every_completed_fix_records_lock_wait_and_hold_even_when_it_fails() -> TestResult {
    let order = Order::new();
    let alice = account("alice@example.com")?;
    let ((), ticket) = block_on(order.fix(vec![alice], async { Ok::<_, &str>(()) }))??;
    drop(ticket);
    assert!(block_on(order.fix_all(async { Err::<(), _>("failed") }))?.is_err());
    assert_count(order.wait_duration(), 2)?;
    assert_count(order.hold_duration(), 2)?;
    Ok(())
}

#[test]
fn snapshot_fixed_after_a_locked_commit_contains_it() -> TestResult {
    let directory = tempfile::tempdir()?;
    let storage = RedbStorage::open(directory.path().join("store.redb"))?;
    let order = Order::new();
    let alice = account("alice@example.com")?;
    block_on(async {
        let (before, old_ticket) = order.fix(vec![alice.clone()], storage.begin_read()).await?;
        assert!(before.account(&alice).await?.is_none());
        drop(old_ticket);

        let credentials = ScramCredentials::provision(
            "order snapshot test password",
            ScramIterations::new(SCRAM_POLICY_ITERATIONS.get())?,
        )?;
        let mut writer = storage.begin_write().await?;
        writer
            .create_account(NewAccount {
                key: alice.clone(),
                credentials,
            })
            .await?;
        let ((), mut commit_ticket) = order.fix(vec![alice.clone()], writer.commit()).await?;
        let (after, mut read_ticket) = order.fix(vec![alice.clone()], storage.begin_read()).await?;
        assert!(after.account(&alice).await?.is_some());
        assert!(before.account(&alice).await?.is_none());
        assert!(is_ready(&mut commit_ticket));
        assert!(!is_ready(&mut read_ticket));
        drop(commit_ticket);
        assert!(is_ready(&mut read_ticket));
        TestResult::Ok(())
    })?
}

#[test]
fn snapshots_fixed_without_commits_share_one_transaction() -> TestResult {
    let directory = tempfile::tempdir()?;
    let storage = RedbStorage::open(directory.path().join("store.redb"))?;
    let order = Order::new();
    let alice = account("alice@example.com")?;
    block_on(async {
        let (first, first_ticket) = order.fix(vec![alice.clone()], storage.begin_read()).await?;
        let (second, mut second_ticket) =
            order.fix(vec![alice.clone()], storage.begin_read()).await?;
        assert!(first.account(&alice).await?.is_none());
        assert!(second.account(&alice).await?.is_none());
        assert!(!is_ready(&mut second_ticket));
        drop(first_ticket);
        assert!(is_ready(&mut second_ticket));
        assert_eq!(
            storage.metrics().read_snapshots().collect::<Vec<_>>(),
            [(ReadSnapshot::Reused, 1), (ReadSnapshot::Opened, 1)],
        );
        TestResult::Ok(())
    })?
}
