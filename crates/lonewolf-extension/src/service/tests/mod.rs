// SPDX-License-Identifier: Apache-2.0

use lonewolf_util::arena::{Arena, ArenaConfig, GlobalChunkAllocator};
use lonewolf_xmpp::stanza::RoutedStanza;

use super::ServiceOutbound;
use crate::delivery::{DeliveryError, DeliveryFuture, HostLookup};

struct MinimalOutbound;

impl HostLookup for MinimalOutbound {
    fn is_local_host(&self, _domain: &str) -> bool {
        false
    }
}

impl ServiceOutbound<GlobalChunkAllocator> for MinimalOutbound {
    fn arena(&self) -> Result<Arena<GlobalChunkAllocator>, DeliveryError> {
        Arena::try_new(ArenaConfig::default()).map_err(|_| DeliveryError)
    }

    fn route<'a>(&'a self, _stanza: RoutedStanza<GlobalChunkAllocator>) -> DeliveryFuture<'a> {
        Box::pin(async { Err(DeliveryError) })
    }
}

#[test]
fn sender_defaults_to_none() {
    assert!(MinimalOutbound.sender().is_none());
}
