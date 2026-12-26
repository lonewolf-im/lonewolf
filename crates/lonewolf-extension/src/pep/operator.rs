// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroUsize;

use lonewolf_storage::account::AccountKey;
use lonewolf_storage::pubsub::{PubsubError, PubsubReads, PubsubWrites, StoredPubsubNode};
use lonewolf_storage::{StorageError, StorageErrorKind};

use super::PepOptions;
use crate::pubsub::{AccessModel, Profile};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StoredNode {
    pub node: String,
    /// `None` when the stored settings cannot be read.
    pub access: Option<AccessModel>,
    pub items: u32,
    pub bytes: u64,
}

impl StoredNode {
    fn new(stored: StoredPubsubNode, profile: &Profile) -> Self {
        Self {
            access: profile.stored_config(&stored).map(|config| config.access),
            node: stored.node,
            items: stored.items,
            bytes: stored.bytes,
        }
    }
}

/// One page of the nodes of `account` in byte order of the name, whether or not its host runs this extension. Reads no
/// items.
///
/// # Errors
///
/// Returns the storage error when the page cannot be read.
pub async fn stored_nodes(
    transaction: &impl PubsubReads,
    account: &AccountKey,
    after: Option<&str>,
    limit: NonZeroUsize,
) -> Result<Vec<StoredNode>, StorageError> {
    let nodes = transaction
        .pubsub_nodes_after(account.as_str(), after, limit)
        .await
        .map_err(storage_error)?;
    // The options of a host do not change who may read a node.
    let profile = PepOptions::default().profile();
    Ok(nodes
        .into_iter()
        .map(|stored| StoredNode::new(stored, &profile))
        .collect())
}

/// Deletes a node of an account whose host does not run this extension, so that nobody has to be told. Returns whether
/// the node existed.
///
/// # Errors
///
/// Returns the storage error when the node cannot be deleted.
pub async fn delete_stored_node(
    transaction: &mut impl PubsubWrites,
    account: &AccountKey,
    node: &str,
) -> Result<bool, StorageError> {
    transaction
        .delete_pubsub_node(account.as_str(), node)
        .await
        .map_err(storage_error)
}

fn storage_error(error: PubsubError) -> StorageError {
    match error {
        PubsubError::Storage(error) => error,
        error => StorageError::with_source(StorageErrorKind::Other, error),
    }
}
