// SPDX-License-Identifier: Apache-2.0

mod access;
mod capabilities;
mod discovery;
mod last_item;
mod metrics;
mod nodes;
mod notifications;
mod publish;
mod retrieve;
mod s2s;
mod subscriptions;

pub use discovery::account_features;

#[path = "../../support/pep.rs"]
mod fixtures;
