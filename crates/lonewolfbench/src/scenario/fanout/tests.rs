// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::report::CounterReport;
use std::collections::BTreeMap;

type TestResult = Result<(), Box<dyn std::error::Error>>;

const TIMEOUT: Duration = Duration::from_millis(20);

fn fanout(members: u32) -> BenchResult<Fanout> {
    Fanout::messages(members, TIMEOUT, TIMEOUT * 2)
}

fn finished(fanout: Fanout) -> MeasurementResult {
    let mut result = MeasurementResult {
        counters: CounterReport::default(),
        latencies: BTreeMap::new(),
        reasons: Vec::new(),
    };
    fanout.finish(&mut result);
    result
}

fn deliveries(result: &MeasurementResult) -> (u64, u64, u64, u64) {
    let c = &result.counters;
    (
        c.deliveries_expected,
        c.deliveries_on_time,
        c.deliveries_late,
        c.deliveries_missing,
    )
}

fn samples(result: &MeasurementResult) -> u64 {
    result.latencies[&LatencyKind::MessageScheduleToOccupant].count
}

#[test]
fn a_message_completes_at_its_latest_copy_in_any_consumption_order() -> TestResult {
    let start = Instant::now();
    let at = |ms| start + Duration::from_millis(ms);
    let mut fanout = fanout(3)?;
    fanout.dispatched(0, start);
    assert_eq!(fanout.deliver(0, 2, at(9))?, Delivery::Counted);
    assert_eq!(fanout.deliver(0, 0, at(4))?, Delivery::Counted);
    assert_eq!(fanout.deliver(0, 1, at(5))?, Delivery::Complete(at(9)));
    assert_eq!(fanout.deliver(0, 1, at(10))?, Delivery::Untracked);
    assert_eq!(fanout.deliver(1, 0, at(10))?, Delivery::Untracked);
    let result = finished(fanout);
    assert_eq!(deliveries(&result), (3, 3, 0, 0));
    assert_eq!(samples(&result), 3);
    assert!(result.reasons.is_empty());
    Ok(())
}

#[test]
fn duplicate_late_and_missing_copies_are_counted_apart() -> TestResult {
    let start = Instant::now();
    let mut fanout = fanout(3)?;
    fanout.dispatched(0, start);
    assert_eq!(fanout.deliver(0, 0, start + TIMEOUT)?, Delivery::Counted);
    assert_eq!(fanout.deliver(0, 0, start + TIMEOUT)?, Delivery::Duplicate);
    assert_eq!(fanout.deliver(0, 1, start)?, Delivery::Counted);
    assert!(fanout.deliver(0, 3, start).is_err());
    let result = finished(fanout);
    assert_eq!(deliveries(&result), (3, 2, 0, 1));
    assert_eq!(samples(&result), 2);
    assert!(result.reasons.is_empty());

    let mut fanout = self::fanout(3)?;
    fanout.dispatched(0, start);
    fanout.deliver(0, 0, start)?;
    fanout.deliver(0, 1, start + TIMEOUT + Duration::from_nanos(1))?;
    let result = finished(fanout);
    assert_eq!(deliveries(&result), (3, 1, 1, 1));
    assert_eq!(samples(&result), 1);
    Ok(())
}

#[test]
fn copies_before_their_schedule_are_refused() -> TestResult {
    let start = Instant::now();
    let mut fanout = fanout(2)?;
    fanout.dispatched(0, start + TIMEOUT);
    assert!(fanout.deliver(0, 0, start).is_err());
    Ok(())
}

#[test]
fn rooms_larger_than_one_word_track_every_place() -> TestResult {
    let start = Instant::now();
    let mut fanout = fanout(65)?;
    fanout.dispatched(0, start);
    for place in 0..64 {
        assert_eq!(fanout.deliver(0, place, start)?, Delivery::Counted);
    }
    assert_eq!(fanout.deliver(0, 0, start)?, Delivery::Duplicate);
    assert_eq!(fanout.deliver(0, 64, start)?, Delivery::Complete(start));
    assert_eq!(deliveries(&finished(fanout)), (65, 65, 0, 0));
    Ok(())
}

fn publishes(members: u32) -> BenchResult<Fanout> {
    Fanout::publishes(members, TIMEOUT, TIMEOUT * 2)
}

/// Finishes the fan-out of a phase that sent this many publishes.
fn finished_publishes(fanout: Fanout, dispatched: u64) -> MeasurementResult {
    let mut result = MeasurementResult {
        counters: CounterReport {
            dispatched,
            ..CounterReport::default()
        },
        latencies: BTreeMap::new(),
        reasons: Vec::new(),
    };
    fanout.finish(&mut result);
    result
}

fn replies(result: &MeasurementResult) -> (u64, u64, u64) {
    let c = &result.counters;
    (c.replies_on_time, c.replies_late, c.replies_missing)
}

#[test]
fn a_publish_completes_with_its_reply_and_every_notification_in_any_order() -> TestResult {
    let start = Instant::now();
    let at = |ms| start + Duration::from_millis(ms);
    let mut fanout = publishes(2)?;
    for sequence in 0..3 {
        fanout.dispatched(sequence, start);
    }
    assert_eq!(fanout.reply(0, at(1))?, Delivery::Counted);
    assert_eq!(fanout.deliver(0, 0, at(2))?, Delivery::Counted);
    assert_eq!(fanout.deliver(0, 1, at(3))?, Delivery::Complete(at(3)));
    assert_eq!(fanout.reply(0, at(4))?, Delivery::Untracked);

    assert_eq!(fanout.deliver(1, 0, at(2))?, Delivery::Counted);
    assert_eq!(fanout.reply(1, at(5))?, Delivery::Counted);
    assert_eq!(fanout.deliver(1, 1, at(4))?, Delivery::Complete(at(4)));

    assert_eq!(fanout.deliver(2, 0, at(2))?, Delivery::Counted);
    assert_eq!(fanout.deliver(2, 1, at(6))?, Delivery::Counted);
    assert_eq!(fanout.reply(2, at(7))?, Delivery::Complete(at(6)));

    let result = finished_publishes(fanout, 3);
    assert_eq!(deliveries(&result), (6, 6, 0, 0));
    assert_eq!(replies(&result), (3, 0, 0));
    let reply = &result.latencies[&LatencyKind::PublishScheduleToReply];
    assert_eq!((reply.count, reply.max_us), (3, Some(7000)));
    let notification = &result.latencies[&LatencyKind::PublishScheduleToNotification];
    assert_eq!((notification.count, notification.max_us), (6, Some(6000)));
    assert!(result.reasons.is_empty());
    Ok(())
}

#[test]
fn a_late_reply_ends_a_publish_late_and_a_missing_one_never_ends_it() -> TestResult {
    let start = Instant::now();
    let late = start + TIMEOUT + Duration::from_nanos(1);
    let mut fanout = publishes(1)?;
    for sequence in 0..3 {
        fanout.dispatched(sequence, start);
    }
    assert_eq!(fanout.deliver(0, 0, start)?, Delivery::Counted);
    assert_eq!(fanout.reply(0, late)?, Delivery::Complete(late));
    assert_eq!(fanout.reply(1, start)?, Delivery::Counted);
    assert_eq!(fanout.reply(1, start)?, Delivery::Duplicate);
    assert_eq!(fanout.deliver(2, 0, start)?, Delivery::Counted);
    let result = finished_publishes(fanout, 3);
    assert_eq!(deliveries(&result), (3, 2, 0, 1));
    assert_eq!(replies(&result), (1, 1, 1));
    assert_eq!(
        result.latencies[&LatencyKind::PublishScheduleToReply].count,
        1
    );
    assert!(result.reasons.is_empty());
    Ok(())
}

#[test]
fn a_second_reply_does_not_make_a_publish_late() -> TestResult {
    let start = Instant::now();
    let late = start + TIMEOUT + Duration::from_nanos(1);
    let mut fanout = publishes(1)?;
    fanout.dispatched(0, start);
    assert_eq!(fanout.reply(0, start)?, Delivery::Counted);
    assert_eq!(fanout.reply(0, late)?, Delivery::Duplicate);
    assert_eq!(fanout.deliver(0, 0, start)?, Delivery::Complete(start));
    Ok(())
}

#[test]
fn a_refused_publish_expects_no_more_notifications() -> TestResult {
    let start = Instant::now();
    let mut fanout = publishes(3)?;
    fanout.dispatched(0, start);
    fanout.dispatched(1, start);
    assert_eq!(fanout.refuse(0), Delivery::Counted);
    assert_eq!(fanout.refuse(0), Delivery::Duplicate);
    assert_eq!(fanout.reply(0, start)?, Delivery::Duplicate);
    assert_eq!(fanout.deliver(0, 1, start)?, Delivery::Refused);
    assert_eq!(fanout.refuse(2), Delivery::Untracked);
    assert_eq!(fanout.reply(1, start)?, Delivery::Counted);
    assert_eq!(fanout.refuse(1), Delivery::Duplicate);
    let result = finished_publishes(fanout, 2);
    assert_eq!(deliveries(&result), (3, 0, 0, 3));
    assert_eq!(replies(&result), (1, 0, 0));
    assert!(result.reasons.is_empty());
    Ok(())
}

#[test]
fn replies_that_do_not_add_up_are_an_accounting_error() -> TestResult {
    let mut fanout = publishes(1)?;
    fanout.dispatched(0, Instant::now());
    let result = finished_publishes(fanout, 2);
    assert_eq!(
        result
            .reasons
            .iter()
            .map(|reason| reason.code)
            .collect::<Vec<_>>(),
        [ReasonCode::AccountingError]
    );
    Ok(())
}

#[test]
fn messages_have_no_replies() -> TestResult {
    let start = Instant::now();
    let mut fanout = fanout(1)?;
    assert!(!fanout.has_replies());
    assert!(publishes(1)?.has_replies());
    fanout.dispatched(0, start);
    assert_eq!(fanout.reply(0, start)?, Delivery::Untracked);
    assert_eq!(fanout.deliver(0, 0, start)?, Delivery::Complete(start));
    let result = finished(fanout);
    assert_eq!(replies(&result), (0, 0, 0));
    assert_eq!(result.latencies.len(), 1);
    Ok(())
}
