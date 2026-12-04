// SPDX-License-Identifier: Apache-2.0

use std::alloc::Layout;
use std::num::NonZeroUsize;
use std::sync::Arc;

use compio::runtime::Runtime;
use lonewolf_util::arena::{Chunk, ChunkAllocator};
use lonewolf_util::pool::{BUCKET_SIZES, MIN_POOL_SIZE, PoolConfig, PooledChunkAllocator};
use lonewolf_xmpp::stanza::RoutedStanza;

use super::super::{compact, retained_charge};
use crate::retention_fixtures;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const PRESENCE: &str = "<presence><show>away</show><status>busy</status></presence>";

#[derive(Debug, PartialEq)]
struct Retention {
    reserved_bytes: usize,
    retained_charge: usize,
}

async fn compacted_presence(pool: &Arc<PooledChunkAllocator>) -> TestResult<Retention> {
    let (stanza, arena) = retention_fixtures::parse(PRESENCE, Arc::clone(pool))
        .await?
        .into_parts();
    let stanza = compact(RoutedStanza::from_parts(stanza, arena));
    Ok(Retention {
        reserved_bytes: stanza.reserved_bytes(),
        retained_charge: retained_charge(&stanza),
    })
}

fn take_buckets_up_to(pool: &PooledChunkAllocator, chunk_bytes: usize) -> TestResult<Vec<Chunk>> {
    let mut held = Vec::new();
    for bucket in pool.stats().buckets {
        if bucket.chunk_bytes > chunk_bytes {
            break;
        }
        let layout = Layout::from_size_align(bucket.chunk_bytes, 8)?;
        for _ in 0..bucket.total_chunks {
            held.push(pool.allocate(layout)?);
        }
    }
    Ok(held)
}

#[test]
fn a_stanza_reserves_the_same_bytes_whatever_buckets_are_empty() -> TestResult {
    let pool = Arc::new(PooledChunkAllocator::try_new(PoolConfig {
        total_bytes: NonZeroUsize::new(MIN_POOL_SIZE).ok_or("zero pool size")?,
        ..PoolConfig::default()
    })?);
    let largest_bucket = BUCKET_SIZES[BUCKET_SIZES.len() - 1];
    Runtime::new()?.block_on(async {
        let idle = compacted_presence(&pool).await?;
        for emptied in [4, 32, 64, 256, 512].map(|kib| kib * 1024) {
            let held = take_buckets_up_to(&pool, emptied)?;
            let heap_allocations = pool.stats().heap_allocation_count;
            assert_eq!(
                compacted_presence(&pool).await?,
                idle,
                "buckets up to {emptied} bytes empty"
            );
            if emptied < largest_bucket {
                assert_eq!(
                    pool.stats().heap_allocation_count,
                    heap_allocations,
                    "buckets up to {emptied} bytes empty"
                );
            }
            for chunk in held {
                unsafe { pool.deallocate(chunk) };
            }
        }
        Ok(())
    })
}
