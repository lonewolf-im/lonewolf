// SPDX-License-Identifier: Apache-2.0

//! Serves the administration API for accounts, their personal eventing nodes, federation connections and
//! conference rooms over a private Unix socket.
//! Access relies on socket permissions.

#[cfg(not(unix))]
compile_error!("Lonewolf supports Unix targets only.");

mod api;
mod deleter;
mod nodes;
mod rooms;
mod s2s;
mod server;

pub use deleter::{AccountDeleter, DeleterError, RecordDeleter};
pub use nodes::{EventingNode, EventingNodes, NodeDeleted, NodePage, NodesError, NodesFuture};
pub use rooms::{
    ConferenceRoom, ConferenceRoomState, ConferenceRooms, MAX_DESTROY_REASON_BYTES, RoomDestroyed,
    RoomPage, RoomSummary, RoomsError, RoomsFuture,
};
pub use s2s::{S2sConnection, S2sConnections, S2sDirection, S2sTlsMode};
pub use server::Server;
