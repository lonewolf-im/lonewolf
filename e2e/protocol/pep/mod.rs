// SPDX-License-Identifier: Apache-2.0

mod access;
mod avatar;
mod bookmark_methods;
mod bookmarks;
mod capabilities;
mod discovery;
mod keys;
mod last_item;
mod legacy_bookmarks;
mod metrics;
mod nodes;
mod notifications;
mod operator;
mod private_bookmarks;
mod private_data;
mod publish;
mod recreation;
mod retrieve;
mod s2s;
mod subscriptions;

pub use discovery::account_features;
pub use fixtures::{commits, write_transactions};

#[path = "../../support/pep.rs"]
mod fixtures;
