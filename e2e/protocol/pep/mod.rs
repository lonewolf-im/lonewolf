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
mod presence_hash;
mod private_bookmarks;
mod private_data;
mod publish;
mod recreation;
mod retrieve;
mod s2s;
mod subscriptions;
mod vcard_photo;

pub use discovery::account_features;
pub use fixtures::{commits, configure, write_transactions};

#[path = "../../support/pep.rs"]
mod fixtures;
