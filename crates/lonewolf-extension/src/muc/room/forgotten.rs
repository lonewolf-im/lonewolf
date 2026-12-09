// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use parking_lot::Mutex as PlMutex;

/// Owners whose account deletion is in progress. No room record of a listed owner is written.
#[derive(Default)]
pub(in crate::muc) struct Forgotten {
    owners: PlMutex<HashSet<Box<str>>>,
}

impl Forgotten {
    /// Lists `owner` until the returned guard drops.
    pub(in crate::muc) fn insert(self: &Arc<Self>, owner: &str) -> ForgetGuard {
        self.owners.lock().insert(owner.into());
        ForgetGuard {
            forgotten: Arc::clone(self),
            owner: owner.into(),
        }
    }

    pub(in crate::muc) fn contains(&self, owner: &str) -> bool {
        self.owners.lock().contains(owner)
    }
}

pub(in crate::muc) struct ForgetGuard {
    forgotten: Arc<Forgotten>,
    owner: Box<str>,
}

impl ForgetGuard {
    pub(in crate::muc) fn owner(&self) -> &str {
        &self.owner
    }
}

impl Drop for ForgetGuard {
    fn drop(&mut self) {
        self.forgotten.owners.lock().remove(&*self.owner);
    }
}

/// Owners of deleted accounts. The room's actor destroys the room before its next command when one of them owns it.
#[derive(Default)]
pub(in crate::muc) struct Condemned(PlMutex<Vec<Box<str>>>);

impl Condemned {
    pub(in crate::muc) fn push(&self, owner: &str) {
        self.0.lock().push(owner.into());
    }

    pub(in crate::muc) fn take(&self) -> Vec<Box<str>> {
        std::mem::take(&mut *self.0.lock())
    }
}
