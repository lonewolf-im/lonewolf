// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use lonewolf_storage::roster::RosterVersion;
use parking_lot::Mutex;

use crate::pubsub::NodeConfig;

/// The deleted nodes that changes can still wait for, by the number that storage gave to each.
#[derive(Default)]
pub(super) struct Endings {
    waiting: Mutex<HashMap<u64, Arc<Deletion>>>,
}

/// What storage no longer tells about a deleted node.
pub(super) struct Deletion {
    /// `None` when the settings could not be read.
    pub(super) config: Option<NodeConfig>,
    /// The version of the owner's roster at the deletion.
    pub(super) roster: RosterVersion,
    /// The full JIDs that had a subscription.
    pub(super) subscribed: Vec<String>,
}

/// Keeps a deletion known until it is dropped.
pub(super) struct Ending {
    endings: Arc<Endings>,
    number: u64,
    deletion: Arc<Deletion>,
}

impl Endings {
    /// Call it before the deletion is committed, so that no one can see that the node is gone and not find it here.
    pub(super) fn add(self: &Arc<Self>, number: u64, deletion: Deletion) -> Ending {
        let deletion = Arc::new(deletion);
        self.waiting.lock().insert(number, Arc::clone(&deletion));
        Ending {
            endings: Arc::clone(self),
            number,
            deletion,
        }
    }

    pub(super) fn get(&self, number: u64) -> Option<Arc<Deletion>> {
        self.waiting.lock().get(&number).cloned()
    }
}

impl Drop for Ending {
    fn drop(&mut self) {
        let mut waiting = self.endings.waiting.lock();
        // A deletion that was not committed can be made again before this one is dropped.
        if waiting
            .get(&self.number)
            .is_some_and(|deletion| Arc::ptr_eq(deletion, &self.deletion))
        {
            waiting.remove(&self.number);
        }
    }
}
