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

    assert!(queue.take_batch(stale).is_empty());
    assert_eq!(queue.take_batch(leader).len(), 1);
    assert!(queue.take_batch(leader).is_empty());
}
