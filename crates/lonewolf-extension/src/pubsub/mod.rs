// SPDX-License-Identifier: Apache-2.0

//! Runs XEP-0060 services over stored nodes. An adapter names each service, relates every requester to it, and
//! delivers the events that an operation returns.

use std::num::{NonZeroU32, NonZeroUsize};
use std::slice;

use lonewolf_storage::pubsub::{PubsubQuota, StoredPubsubNode};

mod access;
mod config;
mod notify;
mod ops;
mod protocol;

#[cfg(test)]
pub(crate) use notify::PARSED_BYTES;
pub(crate) use notify::parse_payload;
pub(crate) use ops::{
    Edit, build_refusal, edit, encode_payload, encode_publication, every_item, item_limit,
    publish_encoded, random_id, retrieve_showing, subscribed_resources, subscribers, unreadable,
};

pub use access::{Access, read_access};
pub use config::{
    AccessModel, ConfigChange, MaxItems, NODE_CONFIG_FORM_TYPE, NodeConfig,
    PUBLISH_OPTIONS_FORM_TYPE, SendLastItem,
};
pub use notify::{
    ADDRESS_NAMESPACE, Addressing, DELAY_NAMESPACE, Notice, is_announced, notification_in,
};
pub use ops::{
    Applied, Context, Publication, Subscribed, configuration, configure, create,
    default_configuration, delete, discover_items, discover_node, publish, purge, retract,
    retrieve, subscribe, unsubscribe,
};
pub use protocol::{
    Action, ConfigForm, Configure, Create, Envelope, Items, Publish, Refusal, Request, Retract,
    Subscription,
};

pub const NAMESPACE: &str = "http://jabber.org/protocol/pubsub";
pub const OWNER_NAMESPACE: &str = "http://jabber.org/protocol/pubsub#owner";
pub const EVENT_NAMESPACE: &str = "http://jabber.org/protocol/pubsub#event";
pub const ERRORS_NAMESPACE: &str = "http://jabber.org/protocol/pubsub#errors";

/// The most bytes of an item besides its text, because parsed markup takes up to 57 times its bytes.
pub(crate) const MAX_MARKUP_BYTES: usize = 65_536;

/// Fixed per adapter.
#[derive(Clone, Debug)]
pub struct Profile {
    pub defaults: NodeConfig,
    pub access_models: &'static [AccessModel],
    /// The nodes that start with a configuration of their own, and take only its access model.
    pub reserved: Vec<(&'static str, NodeConfig)>,
    /// Caps the items of every node, and is what `max` stands for.
    pub max_items: NonZeroU32,
    /// Counts the payload as it is stored. An item of a reserved node has at most 65,536 bytes.
    pub max_item_bytes: NonZeroUsize,
    pub quota: PubsubQuota,
}

impl Profile {
    fn reserved(&self, node: &str) -> Option<&NodeConfig> {
        self.reserved
            .iter()
            .find_map(|(name, config)| (*name == node).then_some(config))
    }

    /// The configuration of a new node.
    pub(crate) fn defaults_of(&self, node: &str) -> &NodeConfig {
        self.reserved(node).unwrap_or(&self.defaults)
    }

    /// The most bytes that a new item of the node can have.
    pub(crate) fn item_bytes(&self, node: &str) -> usize {
        let limit = self.max_item_bytes.get();
        self.reserved(node)
            .map_or(limit, |_| limit.min(MAX_MARKUP_BYTES))
    }

    /// The configuration of a stored node, or `None` when it cannot be read. A reserved node has its own access model,
    /// whatever its record says, because an earlier version let clients change it.
    pub fn stored_config(&self, stored: &StoredPubsubNode) -> Option<NodeConfig> {
        let mut config = NodeConfig::decode(&stored.record)?;
        if let Some(reserved) = self.reserved(&stored.node) {
            config.access = reserved.access;
        }
        Some(config)
    }

    fn access_models_of(&self, node: &str) -> &[AccessModel] {
        self.reserved(node)
            .map_or(self.access_models, |config| slice::from_ref(&config.access))
    }
}

/// How the requester relates to the service.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Standing<'a> {
    Owner,
    /// `groups` are the groups that the service owner put the requester in.
    Contact {
        groups: &'a [&'a str],
    },
    Other,
}

/// What an operation changed, for the adapter to announce after the commit.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Event {
    Published {
        node: String,
        item: String,
        publisher: String,
        published_at: i64,
    },
    Retracted {
        node: String,
        items: Vec<String>,
        /// The request asked to notify subscribers.
        notify: bool,
    },
    /// The items that an item limit removed, oldest first.
    Evicted { node: String, items: Vec<String> },
    /// Every item of the node was removed, which no other event reports.
    Purged { node: String },
    /// The node was removed with its items and subscriptions, which no other event reports.
    Deleted { node: String },
}
