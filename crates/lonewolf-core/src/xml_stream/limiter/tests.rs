// SPDX-License-Identifier: Apache-2.0

use std::error::Error;
use std::pin::pin;
use std::time::{Duration, Instant};

use compio::runtime::Runtime;
use compio::time::timeout;
use futures_util::poll;

use super::*;
use crate::clock::FrozenClock;

struct Observer(Cell<usize>);

impl ReadObserver for Observer {
    fn rate_limited(&self) {
        self.0.set(self.0.get() + 1);
    }
}

type TestResult = Result<(), Box<dyn Error>>;

#[test]
fn acquisition_charges_the_configured_burst_and_refill_rate() -> TestResult {
    let per_second = NonZeroUsize::new(2).ok_or("invalid rate")?;
    let burst = NonZeroUsize::new(2).ok_or("invalid burst")?;
    let start = Instant::now();
    let mut limiter = StanzaLimiter {
        bucket: TokenBucket::new(per_second, burst, start),
    };
    assert!(limiter.bucket.try_take(start));
    assert!(limiter.bucket.try_take(start));
    assert!(!limiter.bucket.try_take(start));
    assert!(!limiter.bucket.try_take(start + Duration::from_millis(250)));
    assert!(limiter.bucket.try_take(start + Duration::from_millis(500)));
    assert!(!limiter.bucket.try_take(start + Duration::from_millis(500)));
    assert!(limiter.bucket.try_take(start + Duration::from_secs(1)));
    Ok(())
}

#[test]
fn acquisition_waits_for_refill_after_the_burst_and_survives_cancellation() -> TestResult {
    Runtime::new()?.block_on(async {
        let clock = FrozenClock::start();
        let mut limiter = StanzaLimiter::new(
            NonZeroUsize::new(20).ok_or("invalid rate")?,
            NonZeroUsize::new(2).ok_or("invalid burst")?,
        );
        let mode = Cell::new(ReadMode::Open);
        let observer = Observer(Cell::new(0));
        limiter.acquire(&mode, &observer).await;
        limiter.acquire(&mode, &observer).await;
        assert_eq!(observer.0.get(), 0);
        assert!(
            timeout(Duration::from_millis(10), limiter.acquire(&mode, &observer))
                .await
                .is_err()
        );
        assert_eq!(observer.0.get(), 1);
        for reported in [2, 3] {
            let mut acquire = pin!(limiter.acquire(&mode, &observer));
            assert!(poll!(acquire.as_mut()).is_pending());
            assert_eq!(observer.0.get(), reported);
            clock.advance(Duration::from_millis(50));
            timeout(Duration::from_secs(5), acquire).await?;
        }
        assert_eq!(observer.0.get(), 3);
        Ok(())
    })
}
