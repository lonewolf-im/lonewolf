// SPDX-License-Identifier: Apache-2.0

//! Stores copied values under one byte budget and freezes them for shared reads.
//!
//! Handles identify an arena without retaining its storage. All returned
//! storage, including metadata and spare capacity, counts against the budget.

use std::alloc::{Layout, alloc, dealloc};
use std::cell::Cell;
use std::fmt;
use std::marker::PhantomData;
use std::mem::{ManuallyDrop, MaybeUninit};
use std::num::NonZeroUsize;
use std::ptr::{self, NonNull};
use std::slice;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering, fence};

use crossbeam_utils::CachePadded;
use zeroize::Zeroize;

pub const DEFAULT_CHUNK_SIZE: usize = 4 * 1024;
pub const DEFAULT_MAX_RESERVED_BYTES: usize = 8 * 1024 * 1024;

static NEXT_ARENA_ID: AtomicUsize = AtomicUsize::new(1);
const IDENTITY_BATCH_SIZE: usize = 1024;

thread_local! {
    static ARENA_IDS: Cell<(usize, usize)> = const { Cell::new((0, 0)) };
}

/// Owns a block without freeing it on drop.
///
/// The owner must return it through its allocator and preserve its layout.
///
/// ```compile_fail
/// use lonewolf_util::arena::Chunk;
///
/// fn duplicate(chunk: Chunk) -> (Chunk, Chunk) {
///     (chunk, chunk)
/// }
/// ```
pub struct Chunk {
    pointer: NonNull<u8>,
    layout: Layout,
}

impl Chunk {
    /// Takes ownership of a block without initializing its bytes.
    ///
    /// # Safety
    ///
    /// The layout must describe the whole writable block and have a nonzero size.
    /// The pointer must satisfy the layout's alignment and remain valid until
    /// deallocation. The caller transfers sole ownership and must keep the
    /// originating allocator alive.
    pub unsafe fn from_raw_parts(pointer: NonNull<u8>, layout: Layout) -> Self {
        Self { pointer, layout }
    }

    pub fn as_ptr(&self) -> *mut u8 {
        self.pointer.as_ptr()
    }

    pub fn capacity(&self) -> usize {
        self.layout.size()
    }

    /// Includes the usable capacity and alignment to preserve for deallocation.
    pub fn layout(&self) -> Layout {
        self.layout
    }

    /// Transfers responsibility for deallocation to the caller.
    pub fn into_raw_parts(self) -> (NonNull<u8>, Layout) {
        (self.pointer, self.layout)
    }
}

// The descriptor gives no safe access to its memory.
unsafe impl Send for Chunk {}
unsafe impl Sync for Chunk {}

/// Supplies both payload storage and ownership metadata.
///
/// # Safety
///
/// Successful allocations must be disjoint and writable for their full layouts.
/// The returned layout must provide at least the requested size and alignment.
/// Blocks must stay valid until returned while the allocator is alive.
/// Moving the allocator must not invalidate its live blocks.
/// Releasing one block must not invalidate any other live block.
/// Allocation and deallocation must be valid on any thread.
pub unsafe trait ChunkAllocator: Send + Sync + 'static {
    /// Returns uninitialized storage with all returned bytes available for use.
    ///
    /// The allocator may return extra capacity. Exhaustion must return an error
    /// without waiting for memory to become available.
    ///
    /// # Errors
    ///
    /// Returns [`AllocationError::UnsupportedLayout`] for zero-sized or other
    /// unsupported layouts, or [`AllocationError::Exhausted`] if allocation
    /// fails.
    fn allocate(&self, layout: Layout) -> Result<Chunk, AllocationError>;

    /// Returns storage without dropping any values it contains.
    ///
    /// # Safety
    ///
    /// The chunk must be a live allocation from this allocator with its
    /// returned layout intact.
    /// No references or pending accesses to the block may remain.
    unsafe fn deallocate(&self, chunk: Chunk);
}

/// Returns the exact requested layout from the global heap without rounding.
#[derive(Clone, Copy, Debug, Default)]
pub struct GlobalChunkAllocator;

// Global allocations are disjoint and remain valid across threads until freed.
unsafe impl ChunkAllocator for GlobalChunkAllocator {
    fn allocate(&self, layout: Layout) -> Result<Chunk, AllocationError> {
        if layout.size() == 0 {
            return Err(AllocationError::UnsupportedLayout);
        }

        let pointer = NonNull::new(unsafe { alloc(layout) }).ok_or(AllocationError::Exhausted)?;
        Ok(Chunk { pointer, layout })
    }

    unsafe fn deallocate(&self, chunk: Chunk) {
        let (pointer, layout) = chunk.into_raw_parts();
        // The caller guarantees sole ownership and the original allocation layout.
        unsafe { dealloc(pointer.as_ptr(), layout) };
    }
}

// Shared ownership preserves the allocator and its allocation contracts.
unsafe impl<A: ChunkAllocator + ?Sized> ChunkAllocator for Arc<A> {
    fn allocate(&self, layout: Layout) -> Result<Chunk, AllocationError> {
        self.as_ref().allocate(layout)
    }

    unsafe fn deallocate(&self, chunk: Chunk) {
        unsafe { self.as_ref().deallocate(chunk) };
    }
}

/// Separates a producer's reference count from the shared allocator's count.
///
/// Clones share this handle's counter; independent handles share only the
/// allocator. One handle per long-lived producer reduces counter contention.
pub struct ChunkAllocatorHandle<A: ChunkAllocator + ?Sized> {
    // Alignment keeps the reference count apart from this read-only allocator pointer.
    owner: Arc<CachePadded<Arc<A>>>,
}

impl<A: ChunkAllocator + ?Sized> ChunkAllocatorHandle<A> {
    /// Allocates bookkeeping on the global heap.
    ///
    /// Allocation failure uses the global allocation error handler.
    pub fn new(allocator: Arc<A>) -> Self {
        Self {
            owner: Arc::new(CachePadded::new(allocator)),
        }
    }
}

impl<A: ChunkAllocator + ?Sized> Clone for ChunkAllocatorHandle<A> {
    fn clone(&self) -> Self {
        Self {
            owner: self.owner.clone(),
        }
    }
}

// Shared ownership keeps the backing allocator alive until all handles are dropped.
unsafe impl<A: ChunkAllocator + ?Sized> ChunkAllocator for ChunkAllocatorHandle<A> {
    fn allocate(&self, layout: Layout) -> Result<Chunk, AllocationError> {
        self.owner.allocate(layout)
    }

    unsafe fn deallocate(&self, chunk: Chunk) {
        unsafe { self.owner.deallocate(chunk) };
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AllocationError {
    UnsupportedLayout,
    /// Global allocation failure can also mean an unsupported size or alignment.
    Exhausted,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ArenaError {
    InvalidConfiguration,
    CapacityOverflow,
    ArenaLimitExceeded,
    IdentityExhausted,
    Allocation(AllocationError),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HandleError {
    WrongArena,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ArenaConfig {
    /// Minimum bytes requested per chunk, including metadata and alignment.
    ///
    /// Larger stored values require larger chunks; requests are not rounded to
    /// size classes.
    pub chunk_size: NonZeroUsize,
    /// Maximum returned capacity, including spare bytes and ownership metadata.
    ///
    /// A chunk that exceeds the remaining budget is returned to the allocator.
    pub max_reserved_bytes: NonZeroUsize,
}

impl Default for ArenaConfig {
    fn default() -> Self {
        Self {
            chunk_size: const { NonZeroUsize::new(DEFAULT_CHUNK_SIZE).unwrap() },
            max_reserved_bytes: const { NonZeroUsize::new(DEFAULT_MAX_RESERVED_BYTES).unwrap() },
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ArenaStats {
    /// Bytes in value layouts, excluding padding between allocations and metadata.
    pub used_bytes: usize,
    /// Total returned capacity, including unused bytes and ownership metadata.
    pub reserved_bytes: usize,
    /// Includes the block that stores ownership metadata.
    pub chunk_count: usize,
}

/// Identifies a value without retaining storage and stays valid through freezing.
///
/// Another arena rejects the handle, even if it reuses the same memory.
pub struct Handle<T: ?Sized + 'static> {
    identity: usize,
    pointer: NonNull<T>,
    _value: PhantomData<fn(*mut T) -> *mut T>,
}

// Access requires a live owner with the same identity and the required borrow.
unsafe impl<T: ?Sized + Send + Sync + 'static> Send for Handle<T> {}
unsafe impl<T: ?Sized + Send + Sync + 'static> Sync for Handle<T> {}

impl<T: ?Sized + 'static> Copy for Handle<T> {}

impl<T: ?Sized + 'static> Clone for Handle<T> {
    fn clone(&self) -> Self {
        *self
    }
}

/// Resolves handles only while their storage owner remains borrowed.
pub trait ArenaRead: sealed::ArenaRead {
    /// Borrows a value from this arena or its frozen storage.
    ///
    /// # Errors
    ///
    /// Returns [`HandleError::WrongArena`] if another arena issued the handle.
    fn get<T: ?Sized + Send + Sync + 'static>(&self, handle: Handle<T>) -> Result<&T, HandleError>;

    /// Whether an owner asked for the storage to be wiped on release.
    fn wipes_on_release(&self) -> bool;
}

mod sealed {
    pub trait ArenaRead {}
}

/// Can move between threads, but cannot be shared between them.
///
/// Keeps its allocator alive and uses it for all storage, including metadata.
/// Dropping the arena returns every chunk; the allocator may cache or free it.
/// Allocations remain valid until the arena or its final frozen owner drops.
/// Zero-sized values and empty slices consume no additional storage.
///
/// ```compile_fail
/// use lonewolf_util::arena::Arena;
///
/// fn require_sync<T: Sync>() {}
/// require_sync::<Arena>();
/// ```
pub struct Arena<A: ChunkAllocator = GlobalChunkAllocator> {
    inner: NonNull<ArenaInner<A>>,
    _exclusive: PhantomData<Cell<()>>,
}

// The owner has exclusive access, and all stored values and the allocator can move across threads.
unsafe impl<A: ChunkAllocator> Send for Arena<A> {}

impl Arena<GlobalChunkAllocator> {
    /// Reserves the first chunk with [`GlobalChunkAllocator`].
    ///
    /// # Errors
    ///
    /// Returns the construction errors described by [`Self::try_new_in`].
    pub fn try_new(config: ArenaConfig) -> Result<Self, ArenaError> {
        Self::try_new_in(config, GlobalChunkAllocator)
    }
}

impl<A: ChunkAllocator> Arena<A> {
    /// Reserves the first chunk before returning so freezing needs no allocation.
    ///
    /// Each arena gets a fresh identity, even when its allocator reuses memory.
    ///
    /// # Errors
    ///
    /// Returns [`ArenaError::InvalidConfiguration`] if the chunk layout is
    /// invalid or the configured chunk size or metadata exceeds the budget,
    /// [`ArenaError::IdentityExhausted`] if no unique identity remains,
    /// [`ArenaError::Allocation`] if the allocator fails, or
    /// [`ArenaError::ArenaLimitExceeded`] if the returned chunk exceeds the
    /// budget.
    pub fn try_new_in(config: ArenaConfig, allocator: A) -> Result<Self, ArenaError> {
        let (metadata_layout, header_offset) = Layout::new::<ArenaInner<A>>()
            .extend(Layout::new::<ChunkHeader>())
            .map_err(|_| ArenaError::InvalidConfiguration)?;
        if config.chunk_size > config.max_reserved_bytes
            || metadata_layout.size() > config.max_reserved_bytes.get()
        {
            return Err(ArenaError::InvalidConfiguration);
        }
        let layout = Layout::from_size_align(
            config.chunk_size.get().max(metadata_layout.size()),
            metadata_layout.align(),
        )
        .map_err(|_| ArenaError::InvalidConfiguration)?;

        let identity = ARENA_IDS.with(|range| take_identity(&NEXT_ARENA_ID, range))?;
        let chunk = allocator.allocate(layout).map_err(ArenaError::Allocation)?;
        let capacity = chunk.capacity();
        if capacity > config.max_reserved_bytes.get() {
            unsafe { allocator.deallocate(chunk) };
            return Err(ArenaError::ArenaLimitExceeded);
        }

        let inner = chunk.pointer.cast::<ArenaInner<A>>();
        // The header and payload are outside the control block's reference range.
        let head = unsafe {
            NonNull::new_unchecked(chunk.as_ptr().add(header_offset).cast::<ChunkHeader>())
        };
        unsafe {
            head.as_ptr().write(ChunkHeader {
                chunk,
                next: None,
                used: metadata_layout.size(),
            });
            inner.as_ptr().write(ArenaInner {
                allocator,
                owners: AtomicUsize::new(1),
                wipe: AtomicBool::new(false),
                identity,
                config,
                stats: ArenaStats {
                    used_bytes: 0,
                    reserved_bytes: capacity,
                    chunk_count: 1,
                },
                head,
            });
        }
        Ok(Self {
            inner,
            _exclusive: PhantomData,
        })
    }

    /// Keeps a copy until the arena's final owner drops.
    ///
    /// # Errors
    ///
    /// Returns [`ArenaError::CapacityOverflow`] if layout or accounting
    /// arithmetic overflows, [`ArenaError::ArenaLimitExceeded`] if another
    /// chunk would exceed the budget, or [`ArenaError::Allocation`] if the
    /// allocator fails. An error preserves existing values and statistics.
    pub fn try_alloc<T: Copy + Send + Sync + 'static>(
        &mut self,
        value: T,
    ) -> Result<Handle<T>, ArenaError> {
        let pointer = self.reserve_slice::<T>(1)?.cast::<T>();
        unsafe { pointer.as_ptr().write(value) };
        Ok(self.handle(pointer))
    }

    /// Copies a slice into storage retained until the arena's final owner drops.
    ///
    /// # Errors
    ///
    /// Returns the allocation errors described by [`Self::try_alloc`].
    pub fn try_alloc_slice_copy<T: Copy + Send + Sync + 'static>(
        &mut self,
        values: &[T],
    ) -> Result<Handle<[T]>, ArenaError> {
        let pointer = self.reserve_slice::<T>(values.len())?;
        unsafe {
            ptr::copy_nonoverlapping(values.as_ptr(), pointer.cast::<T>().as_ptr(), values.len());
        }
        Ok(self.handle(pointer))
    }

    /// Retains a filled slice until the arena's final owner drops.
    ///
    /// # Errors
    ///
    /// Returns the allocation errors described by [`Self::try_alloc`].
    pub fn try_alloc_slice_fill<T: Copy + Send + Sync + 'static>(
        &mut self,
        length: usize,
        value: T,
    ) -> Result<Handle<[T]>, ArenaError> {
        let pointer = self.reserve_slice::<T>(length)?;
        if size_of::<T>() != 0 {
            for index in 0..length {
                unsafe { pointer.cast::<T>().as_ptr().add(index).write(value) };
            }
        }
        Ok(self.handle(pointer))
    }

    /// Retains a string copy until the arena's final owner drops.
    ///
    /// # Errors
    ///
    /// Returns the allocation errors described by [`Self::try_alloc`].
    pub fn try_alloc_str(&mut self, value: &str) -> Result<Handle<str>, ArenaError> {
        let bytes = self.try_alloc_slice_copy(value.as_bytes())?;
        // The copied bytes preserve valid UTF-8 and the slice length.
        let pointer = unsafe { NonNull::new_unchecked(bytes.pointer.as_ptr() as *mut str) };
        Ok(self.handle(pointer))
    }

    /// Borrows the value without retaining storage beyond the owner borrow.
    ///
    /// # Errors
    ///
    /// Returns [`HandleError::WrongArena`] if another arena issued the handle.
    pub fn get<T: ?Sized + Send + Sync + 'static>(
        &self,
        handle: Handle<T>,
    ) -> Result<&T, HandleError> {
        if handle.identity != unsafe { self.inner.as_ref() }.identity {
            return Err(HandleError::WrongArena);
        }
        // Handles are private, typed, and issued only after initialization.
        Ok(unsafe { handle.pointer.as_ref() })
    }

    /// Borrows a value exclusively, preventing access through copied handles.
    ///
    /// # Errors
    ///
    /// Returns [`HandleError::WrongArena`] if another arena issued the handle.
    pub fn get_mut<T: ?Sized + Send + Sync + 'static>(
        &mut self,
        mut handle: Handle<T>,
    ) -> Result<&mut T, HandleError> {
        if handle.identity != unsafe { self.inner.as_ref() }.identity {
            return Err(HandleError::WrongArena);
        }
        // The exclusive owner borrow prevents simultaneous access through copied handles.
        Ok(unsafe { handle.pointer.as_mut() })
    }

    /// Replaces a stored string in place, unless `value` has another length. Returns whether it did.
    ///
    /// # Errors
    ///
    /// Returns [`HandleError::WrongArena`] if another arena issued the handle.
    pub fn overwrite_str(&mut self, handle: Handle<str>, value: &str) -> Result<bool, HandleError> {
        let stored = self.get_mut(handle)?;
        if stored.len() != value.len() {
            return Ok(false);
        }
        // Whole strings replace each other, so the stored bytes stay valid UTF-8.
        unsafe { stored.as_bytes_mut() }.copy_from_slice(value.as_bytes());
        Ok(true)
    }

    /// Transfers ownership without copying or allocating.
    ///
    /// Existing handles remain valid, but mutable borrows are no longer available.
    pub fn freeze(self) -> SharedArena<A> {
        let arena = ManuallyDrop::new(self);
        SharedArena { inner: arena.inner }
    }

    pub fn stats(&self) -> ArenaStats {
        unsafe { self.inner.as_ref() }.stats
    }

    /// Asks the final owner to zero every byte the arena wrote before returning its chunks.
    pub fn wipe_on_release(&self) {
        unsafe { self.inner.as_ref() }.request_wipe();
    }

    /// Whether an owner asked for [`Self::wipe_on_release`].
    pub fn wipes_on_release(&self) -> bool {
        unsafe { self.inner.as_ref() }.wipe.load(Ordering::Relaxed)
    }

    fn reserve_slice<T>(&mut self, length: usize) -> Result<NonNull<[T]>, ArenaError> {
        let layout = Layout::array::<T>(length).map_err(|_| ArenaError::CapacityOverflow)?;
        let pointer = if layout.size() == 0 {
            NonNull::<T>::dangling()
        } else {
            unsafe { self.inner.as_mut() }.allocate(layout)?.cast::<T>()
        };
        Ok(NonNull::slice_from_raw_parts(pointer, length))
    }

    fn handle<T: ?Sized + 'static>(&self, pointer: NonNull<T>) -> Handle<T> {
        Handle {
            identity: unsafe { self.inner.as_ref() }.identity,
            pointer,
            _value: PhantomData,
        }
    }
}

impl<A: ChunkAllocator> Drop for Arena<A> {
    fn drop(&mut self) {
        unsafe { release_storage(self.inner) };
    }
}

impl<A: ChunkAllocator> sealed::ArenaRead for Arena<A> {}

impl<A: ChunkAllocator> ArenaRead for Arena<A> {
    fn get<T: ?Sized + Send + Sync + 'static>(&self, handle: Handle<T>) -> Result<&T, HandleError> {
        self.get(handle)
    }

    fn wipes_on_release(&self) -> bool {
        self.wipes_on_release()
    }
}

/// Shares frozen storage until the final owner drops.
///
/// Borrowed views cannot outlive their owning shared handle. The final owner
/// returns every chunk before dropping the allocator.
///
/// ```compile_fail
/// use lonewolf_util::arena::{Handle, HandleError, SharedArena};
///
/// fn escape(arena: SharedArena, handle: Handle<str>) -> Result<&'static str, HandleError> {
///     arena.get(handle)
/// }
/// ```
pub struct SharedArena<A: ChunkAllocator = GlobalChunkAllocator> {
    inner: NonNull<ArenaInner<A>>,
}

// Frozen storage is immutable. All stored values and the allocator support concurrent access.
unsafe impl<A: ChunkAllocator> Send for SharedArena<A> {}
unsafe impl<A: ChunkAllocator> Sync for SharedArena<A> {}

impl<A: ChunkAllocator> SharedArena<A> {
    /// Borrows the value while this shared owner retains its storage.
    ///
    /// # Errors
    ///
    /// Returns [`HandleError::WrongArena`] if another arena issued the handle.
    pub fn get<T: ?Sized + Send + Sync + 'static>(
        &self,
        handle: Handle<T>,
    ) -> Result<&T, HandleError> {
        if handle.identity != unsafe { self.inner.as_ref() }.identity {
            return Err(HandleError::WrongArena);
        }
        Ok(unsafe { handle.pointer.as_ref() })
    }

    pub fn stats(&self) -> ArenaStats {
        unsafe { self.inner.as_ref() }.stats
    }

    pub fn config(&self) -> ArenaConfig {
        unsafe { self.inner.as_ref() }.config
    }

    pub fn allocator(&self) -> &A {
        &unsafe { self.inner.as_ref() }.allocator
    }

    /// Asks the final owner to zero every byte the arena wrote before returning its chunks.
    pub fn wipe_on_release(&self) {
        unsafe { self.inner.as_ref() }.request_wipe();
    }

    /// Whether an owner asked for [`Self::wipe_on_release`].
    pub fn wipes_on_release(&self) -> bool {
        unsafe { self.inner.as_ref() }.wipe.load(Ordering::Relaxed)
    }
}

impl<A: ChunkAllocator> sealed::ArenaRead for SharedArena<A> {}

impl<A: ChunkAllocator> ArenaRead for SharedArena<A> {
    fn get<T: ?Sized + Send + Sync + 'static>(&self, handle: Handle<T>) -> Result<&T, HandleError> {
        self.get(handle)
    }

    fn wipes_on_release(&self) -> bool {
        self.wipes_on_release()
    }
}

impl<A: ChunkAllocator> Clone for SharedArena<A> {
    /// Shares storage without allocating or copying its contents.
    fn clone(&self) -> Self {
        let owners = &unsafe { self.inner.as_ref() }.owners;
        // Abort before the count can wrap and allow premature deallocation.
        if owners.fetch_add(1, Ordering::Relaxed) >= isize::MAX as usize {
            std::process::abort();
        }
        Self { inner: self.inner }
    }
}

impl<A: ChunkAllocator> Drop for SharedArena<A> {
    fn drop(&mut self) {
        if unsafe { self.inner.as_ref() }
            .owners
            .fetch_sub(1, Ordering::Release)
            == 1
        {
            // All accesses through released owners must finish before freeing storage.
            fence(Ordering::Acquire);
            unsafe { release_storage(self.inner) };
        }
    }
}

struct ArenaInner<A> {
    allocator: A,
    owners: AtomicUsize,
    wipe: AtomicBool,
    identity: usize,
    config: ArenaConfig,
    stats: ArenaStats,
    head: NonNull<ChunkHeader>,
}

impl<A> ArenaInner<A> {
    fn request_wipe(&self) {
        // Each owner's release decrement publishes this store to the final owner.
        self.wipe.store(true, Ordering::Relaxed);
    }
}

impl<A: ChunkAllocator> ArenaInner<A> {
    fn allocate(&mut self, layout: Layout) -> Result<NonNull<u8>, ArenaError> {
        let used_bytes = self
            .stats
            .used_bytes
            .checked_add(layout.size())
            .ok_or(ArenaError::CapacityOverflow)?;
        let mut cursor = Some(self.head);
        while let Some(mut pointer) = cursor {
            let header = unsafe { pointer.as_mut() };
            if let Some(pointer) = header.allocate(layout) {
                self.stats.used_bytes = used_bytes;
                return Ok(pointer);
            }
            cursor = header.next;
        }

        let (combined, offset) = Layout::new::<ChunkHeader>()
            .extend(layout)
            .map_err(|_| ArenaError::CapacityOverflow)?;
        let requested = Layout::from_size_align(
            self.config.chunk_size.get().max(combined.size()),
            combined.align(),
        )
        .map_err(|_| ArenaError::CapacityOverflow)?;
        let remaining = self.config.max_reserved_bytes.get() - self.stats.reserved_bytes;
        if requested.size() > remaining {
            return Err(ArenaError::ArenaLimitExceeded);
        }
        let chunk_count = self
            .stats
            .chunk_count
            .checked_add(1)
            .ok_or(ArenaError::CapacityOverflow)?;
        let chunk = self
            .allocator
            .allocate(requested)
            .map_err(ArenaError::Allocation)?;
        let capacity = chunk.capacity();
        if capacity > remaining {
            unsafe { self.allocator.deallocate(chunk) };
            return Err(ArenaError::ArenaLimitExceeded);
        }

        let head = chunk.pointer.cast::<ChunkHeader>();
        let pointer = unsafe { NonNull::new_unchecked(chunk.as_ptr().add(offset)) };
        unsafe {
            head.as_ptr().write(ChunkHeader {
                chunk,
                next: Some(self.head),
                used: combined.size(),
            });
        }
        self.head = head;
        self.stats = ArenaStats {
            used_bytes,
            reserved_bytes: self.stats.reserved_bytes + capacity,
            chunk_count,
        };
        Ok(pointer)
    }
}

struct ChunkHeader {
    chunk: Chunk,
    next: Option<NonNull<ChunkHeader>>,
    used: usize,
}

impl ChunkHeader {
    fn allocate(&mut self, layout: Layout) -> Option<NonNull<u8>> {
        let cursor = unsafe { self.chunk.as_ptr().add(self.used) };
        let offset = self.used.checked_add(cursor.align_offset(layout.align()))?;
        let end = offset.checked_add(layout.size())?;
        if end > self.chunk.capacity() {
            return None;
        }
        self.used = end;
        Some(unsafe { NonNull::new_unchecked(self.chunk.as_ptr().add(offset)) })
    }
}

fn take_identity(counter: &AtomicUsize, range: &Cell<(usize, usize)>) -> Result<usize, ArenaError> {
    let (mut next, mut end) = range.get();
    if next == end {
        (next, end) = reserve_identities(counter)?;
    }
    range.set((next + 1, end));
    Ok(next)
}

fn reserve_identities(counter: &AtomicUsize) -> Result<(usize, usize), ArenaError> {
    let mut first = counter.load(Ordering::Relaxed);
    loop {
        if first == usize::MAX {
            return Err(ArenaError::IdentityExhausted);
        }
        let end = first.saturating_add(IDENTITY_BATCH_SIZE);
        // This counter reserves disjoint ranges. It does not publish arena storage.
        match counter.compare_exchange_weak(first, end, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => return Ok((first, end)),
            Err(current) => first = current,
        }
    }
}

/// # Safety
///
/// `inner` must be live and have no remaining owners or borrowed views.
unsafe fn release_storage<A: ChunkAllocator>(inner: NonNull<ArenaInner<A>>) {
    let wipe = unsafe { (*inner.as_ptr()).wipe.load(Ordering::Relaxed) };
    // Move the allocator out before returning the block that stores it.
    let allocator = unsafe { ptr::read(&raw const (*inner.as_ptr()).allocator) };
    let mut cursor = Some(unsafe { (*inner.as_ptr()).head });
    while let Some(pointer) = cursor {
        let header = unsafe { pointer.as_ptr().read() };
        cursor = header.next;
        if wipe {
            // Every write, including the header and ownership metadata, stays below the used offset.
            let written = unsafe {
                slice::from_raw_parts_mut(
                    header.chunk.as_ptr().cast::<MaybeUninit<u8>>(),
                    header.used,
                )
            };
            written.zeroize();
        }
        unsafe { allocator.deallocate(header.chunk) };
    }
}

impl fmt::Display for AllocationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::UnsupportedLayout => "unsupported allocation layout",
            Self::Exhausted => "chunk allocation failed",
        })
    }
}

impl std::error::Error for AllocationError {}

impl fmt::Display for ArenaError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfiguration => formatter.write_str("invalid arena configuration"),
            Self::CapacityOverflow => formatter.write_str("arena capacity overflow"),
            Self::ArenaLimitExceeded => formatter.write_str("arena memory limit exceeded"),
            Self::IdentityExhausted => formatter.write_str("arena identities exhausted"),
            Self::Allocation(error) => write!(formatter, "arena allocation failed: {error}"),
        }
    }
}

impl std::error::Error for ArenaError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Allocation(error) => Some(error),
            _ => None,
        }
    }
}

impl fmt::Display for HandleError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::WrongArena => formatter.write_str("handle belongs to another arena"),
        }
    }
}

impl std::error::Error for HandleError {}

#[cfg(test)]
mod tests;
