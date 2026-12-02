// SPDX-License-Identifier: Apache-2.0

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::atomic::{AtomicUsize, Ordering};

use lonewolf_util::arena::{AllocationError, Chunk, ChunkAllocator, GlobalChunkAllocator};

thread_local! {
    static ALLOCATIONS: Cell<Option<usize>> = const { Cell::new(None) };
}

struct TrackingAllocator;

#[global_allocator]
static GLOBAL: TrackingAllocator = TrackingAllocator;

// Thread-local counters cannot allocate, including during thread teardown.
unsafe impl GlobalAlloc for TrackingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let pointer = unsafe { System.alloc(layout) };
        if !pointer.is_null() {
            let _ = ALLOCATIONS.try_with(|count| {
                if let Some(current) = count.get() {
                    count.set(Some(current + 1));
                }
            });
        }
        pointer
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        unsafe { System.dealloc(pointer, layout) };
    }
}

pub(crate) fn allocations_during(operation: impl FnOnce()) -> usize {
    struct Reset;

    impl Drop for Reset {
        fn drop(&mut self) {
            ALLOCATIONS.set(None);
        }
    }

    ALLOCATIONS.set(Some(0));
    let _reset = Reset;
    operation();
    ALLOCATIONS.get().unwrap_or(0)
}

#[derive(Default)]
pub(crate) struct ReservedBytes(AtomicUsize, AtomicUsize);

impl ReservedBytes {
    pub(crate) fn live(&self) -> usize {
        self.0.load(Ordering::SeqCst)
    }

    pub(crate) fn allocations(&self) -> usize {
        self.1.load(Ordering::SeqCst)
    }
}

// Each block keeps the global allocator's layout and ownership contract.
unsafe impl ChunkAllocator for ReservedBytes {
    fn allocate(&self, layout: std::alloc::Layout) -> Result<Chunk, AllocationError> {
        let chunk = GlobalChunkAllocator.allocate(layout)?;
        self.0.fetch_add(chunk.capacity(), Ordering::SeqCst);
        self.1.fetch_add(1, Ordering::SeqCst);
        Ok(chunk)
    }

    unsafe fn deallocate(&self, chunk: Chunk) {
        self.0.fetch_sub(chunk.capacity(), Ordering::SeqCst);
        unsafe { GlobalChunkAllocator.deallocate(chunk) };
    }
}
