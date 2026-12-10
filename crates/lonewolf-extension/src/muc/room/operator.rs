// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use lonewolf_storage::muc::MucRoomError;
use lonewolf_util::arena::ChunkAllocator;

use super::forgotten::Forgotten;
use super::registry::{Ended, Registry};
use super::store::RoomStore;
use crate::service::RoomDestruction;

/// Destroys `room` of `domain` for the operator: fences it so that no later store writes its record, deletes its
/// record, then ends it. The delete is the commit point, so on an error nothing changed.
pub(in crate::muc) async fn destroy<A: ChunkAllocator>(
    registry: &Registry<A>,
    store: &dyn RoomStore,
    forgotten: &Arc<Forgotten>,
    domain: &str,
    room: &str,
    reason: Option<&str>,
) -> Result<RoomDestruction, MucRoomError> {
    let fence = forgotten.fence_room(domain, room);
    let stored = store.delete(room).await?;
    Ok(match registry.end(room, reason) {
        Ended::Nothing if stored => RoomDestruction::Destroyed,
        Ended::Nothing => RoomDestruction::Absent,
        Ended::Removed => RoomDestruction::Destroyed,
        Ended::Condemned(receiver) => RoomDestruction::Ending(Box::pin(async move {
            // The room still runs, so its stores stay refused until its actor answers or the caller gives up.
            let _fence = fence;
            receiver.recv().await.ok().map(|ended| ended || stored)
        })),
    })
}
