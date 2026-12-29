// SPDX-License-Identifier: Apache-2.0

//! Lets a test run several pieces of work in turns, each from one of a few fixed points to the next.

use std::cell::Cell;
use std::future::poll_fn;
use std::task::Poll;

/// Where a piece of work stops.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Point {
    BeforeSnapshot,
    AfterSnapshot,
    Sent,
    /// Another piece of work holds the lock of the account.
    Locked,
    /// Until a change is queued or dropped.
    Idle,
}

thread_local! {
    static IN_STEPS: Cell<bool> = const { Cell::new(false) };
    static REACHED: Cell<Option<Point>> = const { Cell::new(None) };
}

/// Calls `poll`, in which work stops at the next point. Returns this point too, if the work got there.
pub(crate) fn step<T>(poll: impl FnOnce() -> T) -> (T, Option<Point>) {
    IN_STEPS.set(true);
    let polled = poll();
    IN_STEPS.set(false);
    (polled, REACHED.take())
}

/// Does nothing unless a test runs the work in steps.
pub(crate) async fn stop(point: Point) {
    let mut is_over = !IN_STEPS.get();
    poll_fn(|context| {
        if is_over {
            return Poll::Ready(());
        }
        is_over = true;
        REACHED.set(Some(point));
        context.waker().wake_by_ref();
        Poll::Pending
    })
    .await;
}

/// Tells the test where work stops that goes on only when others wake it.
pub(crate) fn note(point: Point) {
    if IN_STEPS.get() {
        REACHED.set(Some(point));
    }
}

/// Stops as long as the lock is taken. The lock itself lets others go first after a time, which no test can repeat.
pub(crate) async fn stop_while_locked(lock: &async_lock::Mutex<()>) {
    while IN_STEPS.get() && lock.try_lock().is_none() {
        stop(Point::Locked).await;
    }
}
