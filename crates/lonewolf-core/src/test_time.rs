// SPDX-License-Identifier: Apache-2.0

use std::future::Future;
use std::time::Duration;

use compio::time::Elapsed;

/// Starts the timer on the first poll, so a test can build the future before it enters a runtime.
pub(crate) async fn timeout<F: Future>(
    duration: Duration,
    future: F,
) -> Result<F::Output, Elapsed> {
    compio::time::timeout(duration, future).await
}
