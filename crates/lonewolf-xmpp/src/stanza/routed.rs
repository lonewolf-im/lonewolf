// SPDX-License-Identifier: Apache-2.0

use std::fmt;
use std::num::NonZeroUsize;

use lonewolf_util::arena::{Arena, ArenaError, ChunkAllocator, HandleError, SharedArena};

use super::{BuildError, Stanza, StanzaRef};
use crate::parser::Parsed;

/// Retains a parsed stanza and its immutable arena across workers.
pub struct RoutedStanza<A: ChunkAllocator> {
    stanza: Stanza,
    arena: SharedArena<A>,
    sharers: NonZeroUsize,
    settled: bool,
}

impl<A: ChunkAllocator> RoutedStanza<A> {
    pub fn from_parsed(parsed: Parsed<Stanza, A>) -> Self {
        let (stanza, arena) = parsed.into_parts();
        Self::from_parts(stanza, arena)
    }

    pub fn from_parts(stanza: Stanza, arena: Arena<A>) -> Self {
        Self {
            stanza,
            arena: arena.freeze(),
            sharers: NonZeroUsize::MIN,
            settled: false,
        }
    }

    /// Freezes one arena shared by both stanzas, which may go to different queues.
    ///
    /// Each stanza answers for the whole arena.
    pub fn from_parts_pair(first: Stanza, second: Stanza, arena: Arena<A>) -> (Self, Self) {
        let arena = arena.freeze();
        (
            Self {
                stanza: first,
                arena: arena.clone(),
                sharers: NonZeroUsize::MIN,
                settled: false,
            },
            Self {
                stanza: second,
                arena,
                sharers: NonZeroUsize::MIN,
                settled: false,
            },
        )
    }

    /// Freezes one arena shared by stanzas that all go to one queue.
    ///
    /// Each stanza answers for an equal part of the arena.
    pub fn from_parts_shared(stanzas: Vec<Stanza>, arena: Arena<A>) -> Vec<Self> {
        Self::freeze_shared(stanzas, arena, true)
    }

    /// Freezes one arena shared by stanzas that go to different queues.
    ///
    /// Each stanza answers for the whole arena.
    pub fn from_parts_independent(stanzas: Vec<Stanza>, arena: Arena<A>) -> Vec<Self> {
        Self::freeze_shared(stanzas, arena, false)
    }

    fn freeze_shared(stanzas: Vec<Stanza>, arena: Arena<A>, split: bool) -> Vec<Self> {
        let mut stanzas = stanzas.into_iter();
        let Some(last) = stanzas.next_back() else {
            return Vec::new();
        };
        let arena = arena.freeze();
        let sharers = if split {
            NonZeroUsize::MIN.saturating_add(stanzas.len())
        } else {
            NonZeroUsize::MIN
        };
        let mut routed = Vec::with_capacity(stanzas.len() + 1);
        routed.extend(stanzas.map(|stanza| Self {
            stanza,
            arena: arena.clone(),
            sharers,
            settled: false,
        }));
        routed.push(Self {
            stanza: last,
            arena,
            sharers,
            settled: false,
        });
        routed
    }

    pub fn resolve(&self) -> Result<StanzaRef<'_, SharedArena<A>>, HandleError> {
        self.stanza.resolve(&self.arena)
    }

    /// Bytes the arena reserves, which other stanzas may share.
    pub fn reserved_bytes(&self) -> usize {
        self.arena.stats().reserved_bytes
    }

    pub fn allocator(&self) -> &A {
        self.arena.allocator()
    }

    /// Asks for the arena to be zeroed when the last stanza that shares it drops.
    pub fn wipe_on_release(&self) {
        self.arena.wipe_on_release();
    }

    /// Whether [`Self::wipe_on_release`] was asked for this stanza or one that shares its arena.
    pub fn wipes_on_release(&self) -> bool {
        self.arena.wipes_on_release()
    }
}

impl<A: ChunkAllocator> RoutedStanza<A> {
    /// Marks the stanza as already examined for compaction.
    pub fn settled(mut self) -> Self {
        self.settled = true;
        self
    }

    /// Reports whether the stanza was already examined for compaction.
    pub fn is_settled(&self) -> bool {
        self.settled
    }

    /// Returns the part of [`Self::reserved_bytes`] that this stanza answers for.
    ///
    /// Stanzas built together in one arena split its storage evenly.
    pub fn retained_share(&self) -> usize {
        self.reserved_bytes() / self.sharers
    }
}

/// Why a copy of a stanza was not made.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CopyError {
    /// The copy needs more storage than the caller allowed.
    DoesNotFit,
    /// An allocation for the copy failed.
    OutOfMemory,
}

impl fmt::Display for CopyError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::DoesNotFit => "copy does not fit the allowed storage",
            Self::OutOfMemory => "copy could not be allocated",
        })
    }
}

impl std::error::Error for CopyError {}

impl CopyError {
    fn from_arena(error: ArenaError) -> Self {
        match error {
            ArenaError::ArenaLimitExceeded | ArenaError::InvalidConfiguration => Self::DoesNotFit,
            _ => Self::OutOfMemory,
        }
    }
}

impl<A: ChunkAllocator + Clone> RoutedStanza<A> {
    /// Copies the stanza with [`StanzaRef::compact_in`] into an arena that reserves at most `max_reserved_bytes`.
    ///
    /// A caller keeps this stanza when the copy does not fit or cannot be allocated. The copy asks for a wipe when
    /// this stanza does.
    ///
    /// # Errors
    ///
    /// Returns [`CopyError::DoesNotFit`] when the copy needs more than `max_reserved_bytes`, or
    /// [`CopyError::OutOfMemory`] when an allocation fails.
    pub fn copied_within(&self, max_reserved_bytes: usize) -> Result<Self, CopyError> {
        let mut config = self.arena.config();
        config.max_reserved_bytes =
            NonZeroUsize::new(max_reserved_bytes).ok_or(CopyError::DoesNotFit)?;
        let mut arena = Arena::try_new_in(config, self.arena.allocator().clone())
            .map_err(CopyError::from_arena)?;
        if self.wipes_on_release() {
            arena.wipe_on_release();
        }
        let stanza = self
            .resolve()
            .map_err(|_| CopyError::DoesNotFit)?
            .compact_in(&mut arena)
            .map_err(|error| match error {
                BuildError::Allocation(error) => CopyError::from_arena(error),
                _ => CopyError::DoesNotFit,
            })?;
        Ok(Self::from_parts(stanza, arena).settled())
    }
}

impl<A: ChunkAllocator> Clone for RoutedStanza<A> {
    fn clone(&self) -> Self {
        Self {
            stanza: self.stanza,
            arena: self.arena.clone(),
            sharers: self.sharers,
            settled: self.settled,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stanza::{Element, MessageType, StanzaNamespace, StanzaType};

    #[test]
    fn from_parts_shared_resolves_three_stanzas_in_order() -> Result<(), Box<dyn std::error::Error>>
    {
        let mut arena = Arena::try_new(Default::default())?;
        let mut stanzas = Vec::with_capacity(3);
        for index in ["0", "1", "2"] {
            let result = Element::builder_in("result", "urn:lonewolf:test:results", &mut arena)?
                .attribute("index", "", index)?
                .build()?;
            stanzas.push(
                Stanza::builder_in(
                    StanzaType::Message(MessageType::Normal),
                    StanzaNamespace::Client,
                    &mut arena,
                )
                .child(result)?
                .build()?,
            );
        }
        let routed = RoutedStanza::from_parts_shared(stanzas, arena);
        assert_eq!(routed.len(), 3);
        for (stanza, index) in routed.iter().zip(["0", "1", "2"]) {
            let view = stanza.resolve()?;
            assert_eq!(view.stanza_type(), StanzaType::Message(MessageType::Normal));
            let result = view
                .children()?
                .next()
                .transpose()?
                .ok_or("missing result")?;
            assert_eq!(result.namespace(), "urn:lonewolf:test:results");
            assert_eq!(result.name(), "result");
            assert_eq!(result.attribute("index", "")?, Some(index));
        }
        Ok(())
    }

    #[test]
    fn a_copy_asks_for_a_wipe_only_when_its_source_does() -> Result<(), Box<dyn std::error::Error>>
    {
        for wipe in [false, true] {
            let mut arena = Arena::try_new(Default::default())?;
            let stanza = Stanza::builder_in(
                StanzaType::Message(MessageType::Normal),
                StanzaNamespace::Client,
                &mut arena,
            )
            .build()?;
            let source = RoutedStanza::from_parts(stanza, arena);
            if wipe {
                source.wipe_on_release();
            }
            let copy = source.copied_within(source.reserved_bytes())?;
            assert_eq!(copy.wipes_on_release(), wipe);
        }
        Ok(())
    }

    #[test]
    fn stanzas_built_in_one_arena_split_its_retained_storage()
    -> Result<(), Box<dyn std::error::Error>> {
        fn stanzas(
            count: usize,
        ) -> Result<
            (
                Vec<Stanza>,
                Arena<lonewolf_util::arena::GlobalChunkAllocator>,
            ),
            Box<dyn std::error::Error>,
        > {
            let mut arena = Arena::try_new(Default::default())?;
            let body = Element::builder_in("body", "urn:lonewolf:test", &mut arena)?
                .text(&"x".repeat(40_000))?
                .build()?;
            let mut stanzas = Vec::new();
            for _ in 0..count {
                stanzas.push(
                    Stanza::builder_in(
                        StanzaType::Message(MessageType::Normal),
                        StanzaNamespace::Client,
                        &mut arena,
                    )
                    .child(body)?
                    .build()?,
                );
            }
            Ok((stanzas, arena))
        }
        let (mut single, arena) = stanzas(1)?;
        let single = RoutedStanza::from_parts(single.remove(0), arena);
        assert_eq!(single.retained_share(), single.reserved_bytes());
        let (mut pair, arena) = stanzas(2)?;
        let second = pair.remove(1);
        let (first, second) = RoutedStanza::from_parts_pair(pair.remove(0), second, arena);
        assert_eq!(first.retained_share(), first.reserved_bytes());
        assert_eq!(first.retained_share(), second.retained_share());
        let (batch, arena) = stanzas(3)?;
        let batch = RoutedStanza::from_parts_shared(batch, arena);
        for stanza in &batch {
            assert_eq!(stanza.retained_share(), stanza.reserved_bytes() / 3);
        }
        let (copies, arena) = stanzas(3)?;
        for stanza in RoutedStanza::from_parts_independent(copies, arena) {
            assert_eq!(stanza.retained_share(), stanza.reserved_bytes());
        }
        Ok(())
    }
}
