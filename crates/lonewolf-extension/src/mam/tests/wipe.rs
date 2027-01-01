// SPDX-License-Identifier: Apache-2.0

use std::alloc::Layout;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::UNIX_EPOCH;

use futures_executor::block_on;
use lonewolf_util::arena::{
    AllocationError, Arena, ArenaConfig, Chunk, ChunkAllocator, GlobalChunkAllocator,
};
use lonewolf_xmpp::stanza::RoutedStanza;

use super::{JULIET, TestResult, key};
use crate::archive::{ArchiveDirection, ArchiveHandler, ArchiveRequest};
use crate::mam::Mam;
use crate::tests::from_stream;

const SECRET: &str = "cauldronburn";

/// Counts the returned chunks that still hold the secret.
#[derive(Default)]
struct Probing(AtomicUsize);

// Filling the block before handing it out keeps every byte initialized for the search.
unsafe impl ChunkAllocator for Probing {
    fn allocate(&self, layout: Layout) -> Result<Chunk, AllocationError> {
        let chunk = GlobalChunkAllocator.allocate(layout)?;
        unsafe { chunk.as_ptr().write_bytes(0, chunk.capacity()) };
        Ok(chunk)
    }

    unsafe fn deallocate(&self, chunk: Chunk) {
        let bytes = unsafe { std::slice::from_raw_parts(chunk.as_ptr(), chunk.capacity()) };
        let held = bytes
            .windows(SECRET.len())
            .any(|window| window == SECRET.as_bytes());
        self.0.fetch_add(held.into(), Ordering::SeqCst);
        unsafe { GlobalChunkAllocator.deallocate(chunk) };
    }
}

#[test]
fn preparing_an_entry_leaves_no_copy_of_a_message_that_asks_for_a_wipe() -> TestResult {
    let source = from_stream(
        "jabber:client",
        &format!(
            "<message from='juliet@capulet.example/balcony' to='romeo@montague.example'><body>Hi</body><x xmlns='http://jabber.org/protocol/muc#user'><password>{SECRET}</password></x></message>"
        ),
    );
    let owner = key(JULIET)?;
    for wipes in [false, true] {
        let allocator = Arc::new(Probing::default());
        let mut arena = Arena::try_new_in(ArenaConfig::default(), Arc::clone(&allocator))?;
        let mut scratch = Arena::try_new_in(ArenaConfig::default(), Arc::clone(&allocator))?;
        if wipes {
            arena.wipe_on_release();
            scratch.wipe_on_release();
        }
        let stanza = source.resolve()?.clone_in(&mut arena)?;
        let stanza = RoutedStanza::from_parts(stanza, arena);
        let request = ArchiveRequest {
            owner: &owner,
            direction: ArchiveDirection::Sent,
            peer: stanza.resolve()?.to()?.ok_or("no recipient")?,
            stanza: &stanza,
            received_at: UNIX_EPOCH,
        };
        let entry = block_on(Mam::new(BTreeMap::new()).prepare(request, &mut scratch))
            .map_err(|error| format!("{error:?}"))?
            .ok_or("no entry")?;
        assert!(std::str::from_utf8(&entry.payload)?.contains(SECRET));
        drop(scratch);
        drop(stanza);
        assert_eq!(allocator.0.load(Ordering::SeqCst) == 0, wipes);
    }
    Ok(())
}
