// SPDX-License-Identifier: Apache-2.0

pub(crate) struct Random(pub(crate) u64);

impl Random {
    pub(crate) fn below(&mut self, limit: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % limit as u64) as usize
    }

    pub(crate) fn pick<'a, T: AsRef<str>>(&mut self, values: &'a [T]) -> &'a str {
        values[self.below(values.len())].as_ref()
    }
}

pub(crate) fn declarations(count: usize) -> String {
    (0..count)
        .map(|index| format!(" xmlns:p{index}='urn:test:{index}'"))
        .collect()
}

/// Counts what each thread does with the heap.
pub(crate) mod heap {
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::cell::Cell;

    struct CountingAllocator;

    #[global_allocator]
    static ALLOCATOR: CountingAllocator = CountingAllocator;

    thread_local! {
        static ALLOCATIONS: Cell<usize> = const { Cell::new(0) };
        static LIVE: Cell<isize> = const { Cell::new(0) };
    }

    fn record(allocations: usize, bytes: isize) {
        ALLOCATIONS.with(|total| total.set(total.get() + allocations));
        LIVE.with(|live| live.set(live.get() + bytes));
    }

    // Thread-local counters with constant initial values cannot allocate.
    unsafe impl GlobalAlloc for CountingAllocator {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            record(1, layout.size() as isize);
            unsafe { System.alloc(layout) }
        }

        unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
            record(0, -(layout.size() as isize));
            unsafe { System.dealloc(pointer, layout) }
        }

        unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, size: usize) -> *mut u8 {
            record(1, size as isize - layout.size() as isize);
            unsafe { System.realloc(pointer, layout, size) }
        }
    }

    pub(crate) fn allocations() -> usize {
        ALLOCATIONS.with(Cell::get)
    }

    /// The bytes that this thread allocated and did not free, which another thread can make negative.
    pub(crate) fn live() -> isize {
        LIVE.with(Cell::get)
    }
}
