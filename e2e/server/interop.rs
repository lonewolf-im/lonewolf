// SPDX-License-Identifier: Apache-2.0

#![expect(
    unreachable_pub,
    reason = "Test targets compile shared fixtures as private modules."
)]
#![expect(
    clippy::disallowed_macros,
    reason = "Integration fixtures report diagnostics on the console."
)]

#[expect(
    dead_code,
    reason = "Each test target uses a different subset of this fixture."
)]
#[path = "support/process.rs"]
mod process;
#[path = "interop/suite.rs"]
mod suite;

mod support {
    #[expect(
        dead_code,
        reason = "Each test target uses a different subset of this fixture."
    )]
    #[path = "../../support/federation/pki.rs"]
    pub mod pki;
}

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;
