// SPDX-License-Identifier: Apache-2.0

use std::alloc::Layout;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::thread;

use parking_lot::Mutex as PlMutex;

use crate::arena::{
    AllocationError, Arena, ArenaConfig, Chunk, ChunkAllocator, GlobalChunkAllocator,
};

const FILL: u8 = 0xa5;
const SECRET: &str = "cauldronburn";

/// Fills each new chunk with `FILL` and keeps a copy of each returned chunk.
#[derive(Default)]
struct ProbingAllocator {
    returned: PlMutex<Vec<Vec<u8>>>,
}

impl ProbingAllocator {
    fn returned(&self) -> Vec<Vec<u8>> {
        std::mem::take(&mut *self.returned.lock())
    }
}

// Filling the block before handing it out keeps every byte initialized for the copy.
unsafe impl ChunkAllocator for ProbingAllocator {
    fn allocate(&self, layout: Layout) -> Result<Chunk, AllocationError> {
        let chunk = GlobalChunkAllocator.allocate(layout)?;
        unsafe { chunk.as_ptr().write_bytes(FILL, chunk.capacity()) };
        Ok(chunk)
    }

    unsafe fn deallocate(&self, chunk: Chunk) {
        let bytes = unsafe { std::slice::from_raw_parts(chunk.as_ptr(), chunk.capacity()) };
        self.returned.lock().push(bytes.to_vec());
        unsafe { GlobalChunkAllocator.deallocate(chunk) };
    }
}

fn small_chunks() -> ArenaConfig {
    ArenaConfig {
        chunk_size: NonZeroUsize::new(256).expect("nonzero chunk size"),
        max_reserved_bytes: NonZeroUsize::new(64 * 1024).expect("nonzero limit"),
    }
}

fn holds_secret(chunk: &[u8]) -> bool {
    chunk
        .windows(SECRET.len())
        .any(|window| window == SECRET.as_bytes())
}

fn fill_with_secrets(
    arena: &mut Arena<Arc<ProbingAllocator>>,
) -> Result<(), Box<dyn std::error::Error>> {
    for _ in 0..64 {
        arena.try_alloc_str(SECRET)?;
        arena.try_alloc(u64::MAX)?;
    }
    Ok(())
}

#[test]
fn marked_arena_zeroes_every_byte_it_wrote_before_returning_its_chunks()
-> Result<(), Box<dyn std::error::Error>> {
    let allocator = Arc::new(ProbingAllocator::default());
    let mut arena = Arena::try_new_in(small_chunks(), allocator.clone())?;
    fill_with_secrets(&mut arena)?;
    let chunks = arena.stats().chunk_count;
    arena.wipe_on_release();
    drop(arena);

    let returned = allocator.returned();
    assert!(chunks > 1, "the test needs several chunks");
    assert_eq!(returned.len(), chunks);
    for chunk in &returned {
        assert!(
            chunk.iter().all(|byte| *byte == 0 || *byte == FILL),
            "a returned chunk keeps bytes the arena wrote"
        );
    }
    Ok(())
}

#[test]
fn unmarked_arena_returns_its_chunks_unchanged() -> Result<(), Box<dyn std::error::Error>> {
    let allocator = Arc::new(ProbingAllocator::default());
    let mut arena = Arena::try_new_in(small_chunks(), allocator.clone())?;
    fill_with_secrets(&mut arena)?;
    drop(arena);

    assert!(allocator.returned().iter().any(|chunk| holds_secret(chunk)));
    Ok(())
}

#[test]
fn a_wipe_asked_by_one_owner_of_a_frozen_arena_covers_the_final_release()
-> Result<(), Box<dyn std::error::Error>> {
    let allocator = Arc::new(ProbingAllocator::default());
    let mut arena = Arena::try_new_in(small_chunks(), allocator.clone())?;
    fill_with_secrets(&mut arena)?;
    let shared = arena.freeze();
    let reader = shared.clone();
    thread::scope(|scope| {
        scope.spawn(move || {
            reader.wipe_on_release();
            drop(reader);
        });
    });
    assert!(allocator.returned().is_empty());
    drop(shared);

    let returned = allocator.returned();
    assert!(!returned.is_empty());
    assert!(returned.iter().all(|chunk| !holds_secret(chunk)));
    Ok(())
}
