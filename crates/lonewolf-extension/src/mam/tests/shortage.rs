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
use lonewolf_xmpp::stanza::{RoutedStanza, StanzaErrorCondition};

use super::{JULIET, TestResult, key, metrics};
use crate::archive::{ArchiveDirection, ArchiveHandler, ArchiveRequest};
use crate::delivery::{Failure, FailureKind, HandlerError};
use crate::mam::Mam;
use crate::tests::from_stream;

struct Limited(AtomicUsize);

// Each block keeps the global allocator's layout and ownership contract.
unsafe impl ChunkAllocator for Limited {
    fn allocate(&self, layout: Layout) -> Result<Chunk, AllocationError> {
        self.0
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .map_err(|_| AllocationError::Exhausted)?;
        GlobalChunkAllocator.allocate(layout)
    }

    unsafe fn deallocate(&self, chunk: Chunk) {
        unsafe { GlobalChunkAllocator.deallocate(chunk) };
    }
}

#[test]
fn a_message_is_refused_when_memory_runs_out() -> TestResult {
    let body = "x".repeat(20_000);
    let source = from_stream(
        "jabber:client",
        &format!(
            "<message from='juliet@capulet.example/balcony' to='romeo@montague.example' type='chat'><body>{body}</body><stanza-id xmlns='urn:xmpp:sid:0' id='i' by='Juliet@capulet.example'/></message>"
        ),
    );
    let owner = key(JULIET)?;
    let mut refused = 0;
    for chunks in 0..100 {
        let allocator = Arc::new(Limited(AtomicUsize::new(usize::MAX)));
        let mut arena = Arena::try_new_in(ArenaConfig::default(), Arc::clone(&allocator))?;
        let stanza = source.resolve()?.clone_in(&mut arena)?;
        let stanza = RoutedStanza::from_parts(stanza, arena);
        let mut scratch = Arena::try_new_in(ArenaConfig::default(), Arc::clone(&allocator))?;
        allocator.0.store(chunks, Ordering::SeqCst);
        let mam = Mam::new(BTreeMap::new());
        let peer = stanza.resolve()?.to()?.ok_or("no recipient")?;
        let request = ArchiveRequest {
            owner: &owner,
            direction: ArchiveDirection::Sent,
            peer,
            stanza: &stanza,
            received_at: UNIX_EPOCH,
        };
        match block_on(mam.prepare(request, &mut scratch)) {
            Ok(Some(_)) => {
                assert!(refused > 3, "{refused}");
                return Ok(());
            }
            Ok(None) => return Err("delivered without an entry".into()),
            Err(error) => {
                refused += 1;
                assert_eq!(
                    error,
                    HandlerError::Internal {
                        condition: StanzaErrorCondition::InternalServerError,
                        failure: Failure {
                            kind: FailureKind::Delivery,
                            operation: "archive_prepare",
                        },
                    }
                );
                assert_eq!(
                    metrics::samples(&mam.metrics)?,
                    [r#"mam_messages_total{outcome="failed"} 1"#]
                );
            }
        }
    }
    Err("no entry with enough memory".into())
}
