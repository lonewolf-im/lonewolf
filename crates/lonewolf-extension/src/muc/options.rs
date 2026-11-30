// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::net::IpAddr;
use std::num::NonZeroUsize;

use lonewolf_xmpp::jid::{MAX_PART_LEN, normalize_domainpart};
use serde::Deserialize;

pub(super) const DEFAULT_MAX_ROOMS: NonZeroUsize = NonZeroUsize::new(1_024).unwrap();
pub(super) const DEFAULT_MAX_OCCUPANTS_PER_ROOM: NonZeroUsize = NonZeroUsize::new(256).unwrap();

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct MucOptions {
    pub(super) domain: Option<String>,
    pub(super) max_rooms: NonZeroUsize,
    pub(super) max_occupants_per_room: NonZeroUsize,
}

impl Default for MucOptions {
    fn default() -> Self {
        Self {
            domain: None,
            max_rooms: DEFAULT_MAX_ROOMS,
            max_occupants_per_room: DEFAULT_MAX_OCCUPANTS_PER_ROOM,
        }
    }
}

impl MucOptions {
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
