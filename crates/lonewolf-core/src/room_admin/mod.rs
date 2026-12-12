// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use async_channel::{Receiver, Sender};
use futures_channel::oneshot;
use lonewolf_admin::{
    ConferenceRoom, ConferenceRoomState, ConferenceRooms, RoomDestroyed, RoomPage, RoomSummary,
    RoomsError, RoomsFuture,
};
use lonewolf_extension::muc::{delete_stored_room, stored_rooms};
use lonewolf_extension::service::{RoomDestruction, RoomFacts, ServiceRoom, ServiceRoomState};
use lonewolf_storage::RedbStorage;
use lonewolf_util::arena::ChunkAllocator;

use crate::clock;
use crate::router::RouterHandle;

const QUEUE_CAPACITY: usize = 16;
const DESTROY_WAIT: Duration = Duration::from_secs(10);

pub(crate) enum RoomRequest {
    List {
        domain: Box<str>,
        after: Option<Box<str>>,
        limit: NonZeroUsize,
        done: oneshot::Sender<Result<RoomPage, RoomsError>>,
    },
    Destroy {
        domain: Box<str>,
        room: Box<str>,
        reason: Option<Box<str>>,
        done: oneshot::Sender<Result<RoomDestroyed, RoomsError>>,
    },
}

/// Once the queue accepts a request, the request runs to its end even if the caller drops its future.
pub(crate) struct RoomAdmin {
    requests: Sender<RoomRequest>,
}

pub(crate) fn channel() -> (Arc<RoomAdmin>, Receiver<RoomRequest>) {
    let (requests, receiver) = async_channel::bounded(QUEUE_CAPACITY);
    (Arc::new(RoomAdmin { requests }), receiver)
}

impl RoomAdmin {
    async fn submit<T>(
        &self,
        request: RoomRequest,
        completed: oneshot::Receiver<Result<T, RoomsError>>,
    ) -> Result<T, RoomsError> {
        self.requests
            .send(request)
            .await
            .map_err(|_| rooms_error("room administration is not running"))?;
        completed
            .await
            .map_err(|_| rooms_error("room request was interrupted"))?
    }
}

impl ConferenceRooms for RoomAdmin {
    fn rooms<'a>(
        &'a self,
        domain: &'a str,
        after: Option<&'a str>,
        limit: NonZeroUsize,
    ) -> RoomsFuture<'a, RoomPage> {
        Box::pin(async move {
            let (done, completed) = oneshot::channel();
            let request = RoomRequest::List {
                domain: Box::from(domain),
                after: after.map(Box::from),
                limit,
                done,
            };
            self.submit(request, completed).await
        })
    }

    fn destroy<'a>(
        &'a self,
        domain: &'a str,
        room: &'a str,
        reason: Option<&'a str>,
    ) -> RoomsFuture<'a, RoomDestroyed> {
        Box::pin(async move {
            let (done, completed) = oneshot::channel();
            let request = RoomRequest::Destroy {
                domain: Box::from(domain),
                room: Box::from(room),
                reason: reason.map(Box::from),
                done,
            };
            self.submit(request, completed).await
        })
    }
}

pub(crate) async fn run<A: ChunkAllocator + Clone>(
    requests: Receiver<RoomRequest>,
    storage: &RedbStorage,
    router: &RouterHandle<A>,
) {
    while let Ok(request) = requests.recv().await {
        match request {
            RoomRequest::List {
                domain,
                after,
                limit,
                done,
            } => {
                let page = list(&domain, after.as_deref(), limit, storage, router).await;
                let _ = done.send(page);
            }
            RoomRequest::Destroy {
                domain,
                room,
                reason,
                done,
            } => {
                let outcome = destroy(&domain, &room, reason.as_deref(), storage, router).await;
                let _ = done.send(outcome);
            }
        }
    }
}

async fn list<A: ChunkAllocator + Clone>(
    domain: &str,
    after: Option<&str>,
    limit: NonZeroUsize,
    storage: &RedbStorage,
    router: &RouterHandle<A>,
) -> Result<RoomPage, RoomsError> {
    let handled = router
        .service(domain)
        .and_then(|route| route.handler.rooms(domain, storage, after, limit));
    let (configured, rooms) = match handled {
        Some(future) => (true, future.await),
        None => (false, stored_rooms(storage, domain, after, limit).await),
    };
    let rooms = rooms.map_err(RoomsError::Storage)?;
    Ok(RoomPage {
        configured,
        rooms: rooms.into_iter().map(conference_room).collect(),
    })
}

async fn destroy<A: ChunkAllocator + Clone>(
    domain: &str,
    room: &str,
    reason: Option<&str>,
    storage: &RedbStorage,
    router: &RouterHandle<A>,
) -> Result<RoomDestroyed, RoomsError> {
    let handled = router
        .service(domain)
        .and_then(|route| route.handler.destroy_room(domain, storage, room, reason));
    let destruction = match handled {
        Some(future) => future.await.map_err(RoomsError::Storage)?,
        None => {
            if delete_stored_room(storage, domain, room)
                .await
                .map_err(RoomsError::Storage)?
            {
                RoomDestruction::Destroyed
            } else {
                RoomDestruction::Absent
            }
        }
    };
    Ok(match destruction {
        RoomDestruction::Absent => RoomDestroyed::NotFound,
        RoomDestruction::Destroyed => RoomDestroyed::Done,
        // Only this wait is bounded: a destroy dropped after its record delete would leave the room in place.
        RoomDestruction::Ending(ending) => {
            match clock::timeout_at(clock::now() + DESTROY_WAIT, ending).await {
                Ok(Some(true)) => RoomDestroyed::Done,
                Ok(Some(false)) => RoomDestroyed::NotFound,
                Ok(None) | Err(()) => RoomDestroyed::Pending,
            }
        }
    })
}

fn conference_room(room: ServiceRoom) -> ConferenceRoom {
    let state = match room.state {
        ServiceRoomState::Live(facts) => ConferenceRoomState::Live(summary(facts)),
        ServiceRoomState::Stored(facts) => ConferenceRoomState::Stored(summary(facts)),
        ServiceRoomState::Undecodable => ConferenceRoomState::Undecodable,
    };
    ConferenceRoom {
        room: room.room,
        state,
    }
}

fn summary(facts: RoomFacts) -> RoomSummary {
    let RoomFacts {
        owners,
        persistent,
        public,
        occupants,
    } = facts;
    RoomSummary {
        owners,
        persistent,
        public,
        occupants,
    }
}

fn rooms_error(message: &'static str) -> RoomsError {
    RoomsError::Other(Box::from(message))
}

#[cfg(test)]
mod tests;
