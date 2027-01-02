// SPDX-License-Identifier: Apache-2.0

use std::pin::{Pin, pin};

use compio::time::sleep;
use futures_channel::oneshot;
use futures_util::future::{Either, select};
use futures_util::poll;

use super::*;
use crate::archive_expiry::{PASS_INTERVAL, run};
use crate::clock::{FrozenClock, FrozenWall};

const MINUTE: Duration = Duration::from_secs(60);

async fn while_running<T>(
    mut task: Pin<&mut impl Future<Output = ()>>,
    done: impl Future<Output = TestResult<T>>,
) -> TestResult<T> {
    match select(task.as_mut(), pin!(done)).await {
        Either::Left(((), _)) => Err("the task ended".into()),
        Either::Right((result, _)) => result,
    }
}

impl Fixture {
    async fn reaches(&self, series: &str, value: u64) -> TestResult {
        while self.sample(series)? < value {
            sleep(MILLI).await;
        }
        assert_eq!(self.sample(series)?, value);
        Ok(())
    }

    fn task(&self, shutdown: impl Future<Output = ()>) -> impl Future<Output = ()> {
        run(
            self.storage.clone(),
            [("one.example".into(), DAY)].into_iter().collect(),
            self.metrics.clone(),
            shutdown,
        )
    }

    /// Returns the row that was there.
    async fn replace_row(&self, archive: &str, position: u64, row: &[u8]) -> TestResult<Vec<u8>> {
        let transaction = self.storage.as_ref().begin_write()?;
        let previous = transaction
            .open_table(ENTRIES)?
            .insert((archive, position), row)?
            .ok_or("no row")?
            .value()
            .to_vec();
        transaction.commit()?;
        // Readers can share a snapshot from before a raw write until the storage itself commits.
        self.storage.begin_write().await?.commit().await?;
        Ok(previous)
    }

    /// Long enough for a pass over this store to end, if one has started.
    async fn no_pass(&self, passes: u64) -> TestResult {
        sleep(Duration::from_millis(50)).await;
        assert_eq!(self.sample(COMPLETED)? + self.sample(FAILED)?, passes);
        Ok(())
    }
}

#[test]
fn passes_start_after_a_minute_and_then_every_hour_until_shutdown() -> TestResult {
    run_test(async {
        let fixture = Fixture::new(&[ALICE]).await?;
        let clock = FrozenClock::start();
        let wall = FrozenWall::at(now());
        fixture
            .store(ALICE, &[DAY + MILLI, 23 * PASS_INTERVAL + MINUTE])
            .await?;
        let (stop, stopped) = oneshot::channel::<()>();
        let mut task = pin!(fixture.task(async {
            let _ = stopped.await;
        }));
        while_running(task.as_mut(), fixture.no_pass(0)).await?;
        clock.advance(MINUTE.saturating_sub(MILLI));
        while_running(task.as_mut(), fixture.no_pass(0)).await?;
        clock.advance(MILLI);
        while_running(task.as_mut(), fixture.reaches(COMPLETED, 1)).await?;
        assert_eq!(fixture.stored(ALICE).await?, Some(1));

        drop(wall);
        let _wall = FrozenWall::at(now() + PASS_INTERVAL);
        clock.advance(PASS_INTERVAL.saturating_sub(MILLI));
        while_running(task.as_mut(), fixture.no_pass(1)).await?;
        assert_eq!(fixture.stored(ALICE).await?, Some(1));
        clock.advance(MILLI);
        while_running(task.as_mut(), fixture.reaches(COMPLETED, 2)).await?;
        assert_eq!(fixture.stored(ALICE).await?, Some(0));
        clock.advance(PASS_INTERVAL);
        while_running(task.as_mut(), fixture.reaches(COMPLETED, 3)).await?;

        drop(stop);
        task.await;
        assert_eq!(fixture.sample(COMPLETED)?, 3);
        Ok(())
    })
}

#[test]
fn a_failed_pass_is_followed_by_the_next_one() -> TestResult {
    run_test(async {
        let fixture = Fixture::new(&[ALICE, BOB]).await?;
        let clock = FrozenClock::start();
        let _wall = FrozenWall::at(now());
        fixture.store_old(ALICE, 1).await?;
        let damaged = fixture.store_old(BOB, 1).await?[0].position();
        let row = fixture.replace_row(BOB, damaged, b"damaged").await?;
        let mut task = pin!(fixture.task(std::future::pending()));
        assert!(poll!(task.as_mut()).is_pending());
        clock.advance(MINUTE);
        while_running(task.as_mut(), async {
            fixture.reaches(FAILED, 1).await?;
            fixture.no_pass(1).await
        })
        .await?;
        assert_eq!(fixture.stored(ALICE).await?, Some(0));
        assert_eq!(
            fixture.samples()?,
            [format!("{EXPIRED} 1"), format!("{FAILED} 1")]
        );

        fixture.replace_row(BOB, damaged, &row).await?;
        clock.advance(PASS_INTERVAL);
        while_running(task.as_mut(), fixture.reaches(COMPLETED, 1)).await?;
        assert_eq!(fixture.stored(BOB).await?, Some(0));
        assert_eq!((fixture.sample(EXPIRED)?, fixture.sample(FAILED)?), (2, 1));
        Ok(())
    })
}

#[test]
fn a_failure_names_the_archive_and_what_was_removed_before_it() -> TestResult {
    run_test(async {
        let fixture = Fixture::new(&[ALICE, BOB]).await?;
        fixture.store_old(ALICE, 3).await?;
        let damaged = fixture.store_old(BOB, 1).await?[0].position();
        fixture.replace_row(BOB, damaged, b"damaged").await?;
        let failure = fixture.pass().await.err().ok_or("completed")?;
        assert_eq!(failure.archive.as_deref(), Some(BOB));
        assert_eq!(failure.removed, 3);
        Ok(())
    })
}

#[test]
fn shutdown_ends_a_pass_between_two_transactions() -> TestResult {
    run_test(async {
        let fixture = Fixture::new(&[ALICE]).await?;
        let clock = FrozenClock::start();
        let _wall = FrozenWall::at(now());
        let total = 3 * BATCH_ENTRIES.get() as u64;
        fixture.store_old(ALICE, total as usize).await?;
        let before = write_count(&fixture.storage)?;
        let opened = || write_count(&fixture.storage).is_ok_and(|count| count > before);
        let mut task = pin!(fixture.task(until(opened)));
        assert!(poll!(task.as_mut()).is_pending());
        clock.advance(MINUTE);
        task.await;
        let removed = fixture.sample(EXPIRED)?;
        assert!(
            (1..=BATCH_ENTRIES.get() as u64).contains(&removed),
            "{removed}"
        );
        assert_eq!(write_count(&fixture.storage)?, before + 1);
        assert_eq!(fixture.samples()?, [format!("{EXPIRED} {removed}")]);
        fixture.assert_consistent(total - removed).await
    })
}
