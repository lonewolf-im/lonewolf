// SPDX-License-Identifier: Apache-2.0

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use lonewolf_xmpp::stanza::escaped_attribute_chars;

/// The most bytes of kept messages one room holds, counting each message's document, nick and ID.
pub(in crate::muc) const MAX_HISTORY_BYTES: usize = 65_536;
const TO_ATTRIBUTE_CHARS: usize = " to=\"\"".len();

/// What the handler keeps of one groupchat before the room sees it.
pub(in crate::muc) struct HistoryCopy {
    /// The kept children as a retained document.
    pub(in crate::muc) xml: Arc<str>,
    /// The characters of the history stanza sent from the room's bare JID, without `to`.
    pub(in crate::muc) chars: usize,
    /// The time in the message's own `<delay/>`, which only an owner's message keeps in history.
    pub(in crate::muc) carried: Option<SystemTime>,
}

/// One reflected message as the room keeps it.
#[derive(Debug, Eq, PartialEq)]
pub(in crate::muc) struct HistoryEntry {
    /// When the room reflected the message, or the earlier time that an owner's message carried.
    pub(in crate::muc) stamp: SystemTime,
    /// The sender's nick when the room reflected the message.
    pub(in crate::muc) nick: Arc<str>,
    pub(in crate::muc) id: Option<Box<str>>,
    pub(in crate::muc) xml: Arc<str>,
    /// The characters of the history stanza sent for this entry, without `to`.
    pub(in crate::muc) chars: usize,
}

impl HistoryEntry {
    pub(in crate::muc) fn new(
        copy: HistoryCopy,
        nick: Arc<str>,
        id: Option<&str>,
        stamp: SystemTime,
    ) -> Self {
        let chars = copy.chars + '/'.len_utf8() + escaped_attribute_chars(&nick);
        Self {
            stamp,
            nick,
            id: id.map(Box::from),
            xml: copy.xml,
            chars,
        }
    }

    fn bytes(&self) -> usize {
        self.xml.len() + self.nick.len() + self.id.as_deref().map_or(0, str::len)
    }
}

/// The limits that a join's `<history/>` sets. An absent limit allows any amount.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(in crate::muc) struct HistoryRequest {
    pub(in crate::muc) maxchars: Option<u32>,
    pub(in crate::muc) maxstanzas: Option<u32>,
    pub(in crate::muc) seconds: Option<u32>,
    pub(in crate::muc) since: Option<SystemTime>,
}

/// A room's recent messages, oldest first.
#[derive(Default)]
pub(in crate::muc) struct History {
    entries: VecDeque<Arc<HistoryEntry>>,
    bytes: usize,
}

fn count(limit: u32) -> usize {
    usize::try_from(limit).unwrap_or(usize::MAX)
}

impl History {
    /// Appends `entry`, then drops the oldest entries while more than `max_entries` or `MAX_HISTORY_BYTES` remain.
    /// An entry that alone exceeds `MAX_HISTORY_BYTES` is not kept and leaves the others in place.
    pub(in crate::muc) fn push(&mut self, entry: HistoryEntry, max_entries: usize) {
        if entry.bytes() > MAX_HISTORY_BYTES {
            return;
        }
        self.bytes += entry.bytes();
        self.entries.push_back(Arc::new(entry));
        self.trim(max_entries);
    }

    /// Drops the oldest entries while more than `max_entries` or `MAX_HISTORY_BYTES` remain.
    pub(in crate::muc) fn trim(&mut self, max_entries: usize) {
        while self.entries.len() > max_entries || self.bytes > MAX_HISTORY_BYTES {
            let Some(oldest) = self.entries.pop_front() else {
                break;
            };
            self.bytes -= oldest.bytes();
        }
    }

    /// The newest entries that meet every limit at time `now`, oldest first. `recipient` is the full JID that each
    /// stanza is addressed to, which `maxchars` counts. An entry outside the time limits does not end the selection,
    /// because it can carry an older time than the entries that arrived before it.
    pub(in crate::muc) fn select(
        &self,
        request: &HistoryRequest,
        max_entries: usize,
        now: SystemTime,
        recipient: &str,
    ) -> Vec<Arc<HistoryEntry>> {
        let max_entries = request
            .maxstanzas
            .map_or(max_entries, |maxstanzas| max_entries.min(count(maxstanzas)));
        let to_chars = TO_ATTRIBUTE_CHARS + escaped_attribute_chars(recipient);
        let mut chars = 0_usize;
        let mut selected: Vec<Arc<HistoryEntry>> = self
            .entries
            .iter()
            .rev()
            .filter(|entry| {
                request.seconds.is_none_or(|seconds| {
                    now.duration_since(entry.stamp).unwrap_or_default()
                        <= Duration::from_secs(seconds.into())
                }) && request.since.is_none_or(|since| entry.stamp >= since)
            })
            .take(max_entries)
            .take_while(|entry| {
                chars = chars.saturating_add(entry.chars + to_chars);
                request
                    .maxchars
                    .is_none_or(|maxchars| chars <= count(maxchars))
            })
            .cloned()
            .collect();
        selected.reverse();
        selected
    }

    #[cfg(test)]
    pub(in crate::muc) fn entries(&self) -> impl Iterator<Item = &HistoryEntry> {
        self.entries.iter().map(|entry| &**entry)
    }

    #[cfg(test)]
    pub(in crate::muc) fn bytes(&self) -> usize {
        self.bytes
    }
}
