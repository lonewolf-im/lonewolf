// SPDX-License-Identifier: Apache-2.0

use std::cell::Cell;
use std::future::{Future, poll_fn};
use std::num::NonZeroUsize;
use std::task::Poll;

use lonewolf_util::token_bucket::TokenBucket;

use super::reader::{ReadMode, ReadObserver};

pub(crate) struct StanzaLimiter {
    bucket: TokenBucket,
}

impl StanzaLimiter {
    pub(crate) fn new(per_second: NonZeroUsize, burst: NonZeroUsize) -> Self {
        Self {
            bucket: TokenBucket::new(per_second, burst, crate::clock::now()),
        }
    }

    #[cfg(test)]
    pub(crate) fn available(&self) -> usize {
        self.bucket.available()
    }

    pub(crate) async fn acquire(&mut self, mode: &Cell<ReadMode>, observer: &impl ReadObserver) {
        let mut reported = false;
        while mode.get() == ReadMode::Open {
            let now = crate::clock::now();
            if self.bucket.try_take(now) {
                break;
            }
            let mut wait =
                std::pin::pin!(crate::clock::sleep_until(now + self.bucket.refill_delay()));
            poll_fn(|cx| {
                if mode.get() != ReadMode::Open {
                    Poll::Ready(())
                } else {
                    let result = wait.as_mut().poll(cx);
                    if result.is_pending() && !reported {
                        observer.rate_limited();
                        reported = true;
                    }
                    result
                }
            })
            .await;
        }
    }
}

#[cfg(test)]
mod tests;
