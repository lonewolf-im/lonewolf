// SPDX-License-Identifier: Apache-2.0

use std::pin::pin;

use futures_executor::block_on;

use crate::redb::appends::{AppendQueue, Turn};
use crate::tests::poll;

#[test]
fn a_full_queue_admits_an_append_when_another_leaves() {
    let queue = AppendQueue::new();
    let mut places: Vec<_> = (0..1_024)
        .map(|_| block_on(queue.join(Vec::new())))
        .collect();
    let mut next = pin!(queue.join(Vec::new()));
    assert!(poll(next.as_mut()).is_pending());
    places.pop();
    assert!(poll(next.as_mut()).is_ready());
}

#[test]
fn an_append_that_waits_for_a_full_queue_is_admitted_after_a_batch() {
    let queue = AppendQueue::new();
    let places: Vec<_> = (0..1_024)
        .map(|_| block_on(queue.join(Vec::new())))
        .collect();
    let mut next = pin!(queue.join(Vec::new()));
    assert!(poll(next.as_mut()).is_pending());
    drop(queue.take_batch(places[0].ticket()));
    assert!(poll(next.as_mut()).is_ready());
}

#[test]
fn only_the_leader_takes_a_batch() {
    let queue = AppendQueue::new();
    let mut first = block_on(queue.join(Vec::new()));
    let mut second = block_on(queue.join(Vec::new()));
    let (stale, leader) = (first.ticket(), second.ticket());
    assert!(matches!(block_on(first.turn()), Turn::Lead));
    assert!(poll(pin!(second.turn())).is_pending());
    drop(first);

    assert!(queue.take_batch(stale).calls.is_empty());
    assert_eq!(queue.take_batch(leader).calls.len(), 1);
    assert!(queue.take_batch(leader).calls.is_empty());
}

#[test]
fn calls_that_a_batch_gives_back_go_first() {
    let queue = AppendQueue::new();
    let first = block_on(queue.join(Vec::new()));
    let mut second = block_on(queue.join(Vec::new()));
    let mut third = block_on(queue.join(Vec::new()));
    let mut batch = queue.take_batch(first.ticket());
    let mut late = block_on(queue.join(Vec::new()));
    assert!(poll(pin!(second.turn())).is_pending());
    assert!(poll(pin!(late.turn())).is_pending());

    batch.settle(1);
    assert_eq!(batch.calls.len(), 1);
    assert!(matches!(block_on(second.turn()), Turn::Lead));
    assert!(poll(pin!(third.turn())).is_pending());
    assert!(poll(pin!(late.turn())).is_pending());
    assert_eq!(queue.take_batch(second.ticket()).calls.len(), 3);
}

#[test]
fn a_call_dropped_while_a_batch_holds_it_is_not_given_back() {
    let queue = AppendQueue::new();
    let first = block_on(queue.join(Vec::new()));
    let second = block_on(queue.join(Vec::new()));
    let mut third = block_on(queue.join(Vec::new()));
    let mut batch = queue.take_batch(first.ticket());
    drop(second);
    batch.settle(1);
    assert!(matches!(block_on(third.turn()), Turn::Lead));
    assert_eq!(queue.take_batch(third.ticket()).calls.len(), 1);
}

#[test]
fn a_batch_lost_in_a_panic_lets_the_next_append_lead() {
    let queue = AppendQueue::new();
    let first = block_on(queue.join(Vec::new()));
    let batch = queue.take_batch(first.ticket());
    let mut next = block_on(queue.join(Vec::new()));
    assert!(poll(pin!(next.turn())).is_pending());
    drop(batch);
    assert!(matches!(block_on(next.turn()), Turn::Lead));
}
