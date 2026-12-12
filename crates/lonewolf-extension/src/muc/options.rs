// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::net::IpAddr;
use std::num::NonZeroUsize;

use lonewolf_xmpp::jid::{MAX_PART_LEN, normalize_domainpart};
use serde::Deserialize;

pub(super) const DEFAULT_MAX_ROOMS: NonZeroUsize = NonZeroUsize::new(1_024).unwrap();
pub(super) const DEFAULT_MAX_OCCUPANTS_PER_ROOM: NonZeroUsize = NonZeroUsize::new(256).unwrap();
pub(super) const DEFAULT_MAX_MESSAGE_BYTES: usize = 8_192;
pub(super) const MIN_MESSAGE_BYTES: usize = 1_024;
pub(super) const MAX_MESSAGE_BYTES: usize = 65_536;
pub(super) const DEFAULT_MAX_HISTORY_MESSAGES: usize = 20;
pub(super) const MAX_HISTORY_MESSAGES: usize = 100;
pub(super) const DEFAULT_MAX_AFFILIATIONS_PER_ROOM: NonZeroUsize =
    NonZeroUsize::new(1_024).unwrap();
pub(super) const MAX_AFFILIATIONS_PER_ROOM: usize = 2_048;

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct MucOptions {
    pub(super) domain: Option<String>,
    pub(super) max_rooms: NonZeroUsize,
    pub(super) max_occupants_per_room: NonZeroUsize,
    pub(super) max_message_bytes: usize,
    pub(super) max_history_messages: usize,
    pub(super) max_affiliations_per_room: NonZeroUsize,
}

impl Default for MucOptions {
    fn default() -> Self {
        Self {
            domain: None,
            max_rooms: DEFAULT_MAX_ROOMS,
            max_occupants_per_room: DEFAULT_MAX_OCCUPANTS_PER_ROOM,
            max_message_bytes: DEFAULT_MAX_MESSAGE_BYTES,
            max_history_messages: DEFAULT_MAX_HISTORY_MESSAGES,
            max_affiliations_per_room: DEFAULT_MAX_AFFILIATIONS_PER_ROOM,
        }
    }
}

impl MucOptions {
    pub(super) fn message_bytes_limit(&self) -> Result<NonZeroUsize, String> {
        NonZeroUsize::new(self.max_message_bytes)
            .filter(|max| (MIN_MESSAGE_BYTES..=MAX_MESSAGE_BYTES).contains(&max.get()))
            .ok_or_else(|| {
                format!(
                    "max_message_bytes must be between {MIN_MESSAGE_BYTES} and {MAX_MESSAGE_BYTES}"
                )
            })
    }

    pub(super) fn history_messages_limit(&self) -> Result<usize, String> {
        if self.max_history_messages > MAX_HISTORY_MESSAGES {
            return Err(format!(
                "max_history_messages must be between 0 and {MAX_HISTORY_MESSAGES}"
            ));
        }
        Ok(self.max_history_messages)
    }

    pub(super) fn affiliations_limit(&self) -> Result<NonZeroUsize, String> {
        if self.max_affiliations_per_room.get() > MAX_AFFILIATIONS_PER_ROOM {
            return Err(format!(
                "max_affiliations_per_room must be between 1 and {MAX_AFFILIATIONS_PER_ROOM}"
            ));
        }
        Ok(self.max_affiliations_per_room)
    }

    /// Returns the configured domain, or `conference.<host>` when none is configured.
    pub(super) fn conference_domain(&self, host: &str) -> Result<Box<str>, String> {
        let domain = match &self.domain {
            Some(domain) => Cow::Borrowed(domain.as_str()),
            None if host.trim_matches(['[', ']']).parse::<IpAddr>().is_ok() => {
                return Err("domain is required when the host is an IP literal".into());
            }
            None => Cow::Owned(format!("conference.{host}")),
        };
        let mut buffer = [0; MAX_PART_LEN];
        match normalize_domainpart(&domain, &mut buffer) {
            Ok(normalized) if normalized == domain => Ok(domain.into()),
            Ok(_) => Err(format!("domain {domain:?} is not normalized")),
            Err(_) => Err(format!("domain {domain:?} is not a valid domain name")),
        }
    }
}
