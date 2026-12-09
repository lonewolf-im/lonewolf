// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::ops::Bound;

use parking_lot::Mutex as PlMutex;

/// The open public rooms of one conference domain, by room ID in ascending byte order, with their names.
#[derive(Default)]
pub(in crate::muc) struct Listing {
    rooms: PlMutex<BTreeMap<Box<str>, Option<Box<str>>>>,
}

impl Listing {
    pub(in crate::muc) fn set(&self, room: &str, name: Option<&str>) {
        let name = name.map(Box::from);
        let mut rooms = self.rooms.lock();
        match rooms.get_mut(room) {
            Some(listed) => *listed = name,
            None => {
                rooms.insert(room.into(), name);
            }
        }
    }

    pub(in crate::muc) fn remove(&self, room: &str) {
        self.rooms.lock().remove(room);
    }

    /// Runs `read` with the lock held, so every value it reads belongs to one moment.
    pub(in crate::muc) fn read<T>(&self, read: impl FnOnce(ListedRooms<'_>) -> T) -> T {
        let rooms = self.rooms.lock();
        read(ListedRooms { rooms: &rooms })
    }
}

#[derive(Clone, Copy)]
pub(in crate::muc) struct ListedRooms<'a> {
    rooms: &'a BTreeMap<Box<str>, Option<Box<str>>>,
}

impl<'a> ListedRooms<'a> {
    /// Rooms strictly after `after` in list order (`None`: from the first); `after` need not be listed.
    pub(in crate::muc) fn after(
        self,
        after: Option<&str>,
    ) -> impl Iterator<Item = (&'a str, Option<&'a str>)> + use<'a> {
        let start = after.map_or(Bound::Unbounded, Bound::Excluded);
        self.rooms
            .range::<str, _>((start, Bound::Unbounded))
            .map(|(room, name)| (&**room, name.as_deref()))
    }
}

#[cfg(test)]
mod tests;
