// SPDX-License-Identifier: Apache-2.0

use std::error::Error;

use futures_executor::block_on;
use lonewolf_storage::RedbStorage;
use lonewolf_util::arena::{Arena, ArenaConfig, GlobalChunkAllocator};
use lonewolf_xmpp::stanza::{RoutedStanza, StanzaErrorCondition};

use super::reply::{TestArena, request};
use crate::HostOptions;
use crate::delivery::{DeliveryError, DeliveryFuture, HostLookup};
use crate::muc::Muc;
use crate::service::{ServiceContext, ServiceHandler, ServiceOutbound};

struct RefusingOutbound;

impl HostLookup for RefusingOutbound {
    fn is_local_host(&self, _domain: &str) -> bool {
        true
    }
}

impl ServiceOutbound<GlobalChunkAllocator> for RefusingOutbound {
    fn arena(&self) -> Result<Arena<GlobalChunkAllocator>, DeliveryError> {
        Ok(Arena::try_new(ArenaConfig::default())?)
    }

    fn route<'a>(&'a self, _stanza: RoutedStanza<GlobalChunkAllocator>) -> DeliveryFuture<'a> {
        Box::pin(async { Err(DeliveryError) })
    }
}

#[test]
fn undeliverable_discovery_reply_is_an_unlogged_internal_server_error() -> Result<(), Box<dyn Error>>
{
    let muc = Muc::<GlobalChunkAllocator>::from_hosts(&[HostOptions {
        domain: "localhost",
        options: None,
    }])
    .map_err(|error| error.reason)?;
    let mut arena: TestArena = Arena::try_new(ArenaConfig::default())?;
    let stanza = request(0, &mut arena)?;
    let directory = tempfile::tempdir()?;
    let storage = RedbStorage::open(directory.path().join("lonewolf.dat"))?;
    let error = block_on(<Muc<GlobalChunkAllocator> as ServiceHandler<
        GlobalChunkAllocator,
        RedbStorage,
    >>::route(
        &muc,
        RoutedStanza::from_parts(stanza, arena),
        ServiceContext {
            domain: "conference.localhost",
            storage: &storage,
            outbound: &RefusingOutbound,
        },
    ))
    .err()
    .ok_or("undeliverable reply was reported as handled")?;
    assert_eq!(error.condition(), StanzaErrorCondition::InternalServerError);
    assert_eq!(error.failure(), None);
    Ok(())
}
