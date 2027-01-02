// SPDX-License-Identifier: Apache-2.0

//! Answers the queries of XEP-0313 from one archive, whoever owns it.

mod page;
mod parse;
#[cfg(test)]
mod tests;

use std::num::NonZeroUsize;
use std::time::{SystemTime, UNIX_EPOCH};

use lonewolf_storage::archive::{
    ArchiveError, ArchiveOrder, ArchivePage, ArchiveRange, ArchiveReads,
};
use lonewolf_util::arena::{Arena, ArenaRead, ChunkAllocator};
use lonewolf_xmpp::jid::JidRef;
use lonewolf_xmpp::stanza::{BuildError, Element, ElementRef, Stanza, StanzaErrorCondition, rsm};

use crate::REPLAY_PAGE_BYTES;
use crate::archive::{ARCHIVE_ID_BYTES, ArchiveId, id_text};
use crate::delivery::{Failure, FailureKind, HandlerError};
use crate::time::{MILLIS_STAMP_BYTES, stamp_millis};
use page::{End, Page};
pub(crate) use parse::{Query, form, parse};

pub(crate) const NAMESPACE: &str = "urn:xmpp:mam:2";
pub(crate) const EXTENDED_FEATURE: &str = "urn:xmpp:mam:2#extended";
pub(crate) const GROUPCHAT_FIELD_FEATURE: &str = "urn:xmpp:mam:2#groupchat-field";
const DEFAULT_PAGE_ENTRIES: u32 = 50;
const MAX_PAGE_ENTRIES: u32 = 100;
const MAX_IDS: usize = 100;
/// Every result of a page repeats the query's ID.
const MAX_QUERY_ID_BYTES: usize = 1_024;
/// How many entries one read takes when most of them can fail the filter. Their metadata has no other limit.
const SCAN_ENTRIES: NonZeroUsize = NonZeroUsize::new(256).unwrap();
/// Bounds the time of one query, because the messages of the account wait for it.
pub(crate) const SCAN_LIMIT: ScanLimit = ScanLimit {
    entries: NonZeroUsize::new(50_000).unwrap(),
    bytes: NonZeroUsize::new(16_777_216).unwrap(),
};

/// How much one query may read, whether it matches or not. The last read can pass the bytes.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ScanLimit {
    pub(crate) entries: NonZeroUsize,
    pub(crate) bytes: NonZeroUsize,
}

pub(crate) struct Scope<'a> {
    /// The bare JID of the archive, which is also its name in storage.
    pub(crate) archive: JidRef<'a>,
    /// Entries below this position do not exist for the requester.
    pub(crate) oldest: u64,
    /// Whether the requester may filter by `with`. Otherwise the field gets `forbidden`.
    pub(crate) with_allowed: bool,
    /// Whether the archive knows the `include-groupchat` field. Otherwise it is an unknown field.
    pub(crate) groupchat_field: bool,
    pub(crate) scan_limit: ScanLimit,
}

/// Turns one stored entry into the message inside `<forwarded/>`.
pub(crate) trait Render<A: ChunkAllocator> {
    /// Whether the entry matches a `with` that names a resource.
    fn matches(&self, meta: &[u8], full: &str) -> bool;

    /// The children of `content` are the children of the message. Returns `None` for metadata that it cannot read.
    fn message<R: ArenaRead>(
        &self,
        meta: &[u8],
        content: Option<&ElementRef<'_, R>>,
        arena: &mut Arena<A>,
    ) -> Result<Option<Element>, BuildError>;
}

pub(crate) struct Answer {
    /// Addressed from the archive to the requester, in sending order.
    pub(crate) results: Vec<Stanza>,
    pub(crate) fin: Element,
}

/// Inclusive positions. They select nothing when the first one is above the last one.
type Span = (u64, u64);

pub(crate) async fn run<A, T, V>(
    reads: &T,
    scope: &Scope<'_>,
    query: &Query<'_>,
    requester: JidRef<'_>,
    render: &V,
    arena: &mut Arena<A>,
) -> Result<Answer, HandlerError>
where
    A: ChunkAllocator,
    T: ArchiveReads,
    V: Render<A>,
{
    if query.include_groupchat && !scope.groupchat_field {
        return Err(StanzaErrorCondition::FeatureNotImplemented.into());
    }
    if query.with.is_some() && !scope.with_allowed {
        return Err(StanzaErrorCondition::Forbidden.into());
    }
    let range = range(reads, scope, query).await?;
    let mut ids = Vec::with_capacity(query.ids.len());
    for id in &query.ids {
        ids.push(known(reads, scope, id).await?);
    }
    let order = match query.paging.position {
        rsm::Position::Before(_) | rsm::Position::End => ArchiveOrder::NewestFirst,
        _ => ArchiveOrder::OldestFirst,
    };
    let limit = query.paging.max.unwrap_or(DEFAULT_PAGE_ENTRIES);
    let limit = limit.min(MAX_PAGE_ENTRIES) as usize;
    let mut page = Page::new(scope.archive, requester, query.query_id, limit, arena)?;
    let source = Source {
        reads,
        archive: scope.archive.as_str(),
        with: query.with,
        order,
        scan_limit: scope.scan_limit,
        render,
    };
    let end = match range {
        None => End::Complete,
        Some(range) if query.ids.is_empty() => source.fill(&mut page, [range]).await?,
        Some((from, through)) => {
            ids.retain(|position| (from..=through).contains(position));
            ids.sort_unstable();
            ids.dedup();
            if order == ArchiveOrder::NewestFirst {
                ids.reverse();
            }
            let spans = ids.into_iter().map(|position| (position, position));
            source.fill(&mut page, spans).await?
        }
    };
    page.finish(end, order, query.flipped)
}

/// The positions that the query's times and IDs select, or `None` when they end before every position.
async fn range<T: ArchiveReads>(
    reads: &T,
    scope: &Scope<'_>,
    query: &Query<'_>,
) -> Result<Option<Span>, HandlerError> {
    let (after, before) = match query.paging.position {
        rsm::Position::After(id) => (Some(id), None),
        rsm::Position::Before(id) => (None, Some(id)),
        _ => (None, None),
    };
    let mut from = scope.oldest.max(query.start.map_or(0, first_position));
    // `None` stands for the time before every position, and sorts there.
    let mut through = query.end.map_or(Some(u64::MAX), last_position);
    for id in [query.after_id, after].into_iter().flatten() {
        from = from.max(known(reads, scope, id).await? + 1);
    }
    for id in [query.before_id, before].into_iter().flatten() {
        through = through.min(known(reads, scope, id).await?.checked_sub(1));
    }
    Ok(through.map(|through| (from, through)))
}

fn first_position(start: SystemTime) -> u64 {
    let Ok(after) = start.duration_since(UNIX_EPOCH) else {
        return 0;
    };
    let millis = after.as_nanos().div_ceil(1_000_000);
    ArchiveId::first_position(u64::try_from(millis).unwrap_or(u64::MAX))
}

fn last_position(end: SystemTime) -> Option<u64> {
    let millis = end.duration_since(UNIX_EPOCH).ok()?.as_millis();
    Some(ArchiveId::last_position(
        u64::try_from(millis).unwrap_or(u64::MAX),
    ))
}

/// The position of the entry that `id` names, or `item-not-found`.
async fn known<T: ArchiveReads>(
    reads: &T,
    scope: &Scope<'_>,
    id: &str,
) -> Result<u64, HandlerError> {
    let missing = StanzaErrorCondition::ItemNotFound;
    let id = id.parse::<ArchiveId>().map_err(|_| missing)?;
    if id.position() < scope.oldest {
        return Err(missing.into());
    }
    // Unlike a read of the entry, this copies no payload.
    let found = reads
        .archive_bounds(scope.archive.as_str(), id.position())
        .await
        .map_err(storage_error)?;
    match found {
        Some((first, _)) if first == id => Ok(id.position()),
        _ => Err(missing.into()),
    }
}

struct Source<'a, T, V> {
    reads: &'a T,
    archive: &'a str,
    with: Option<JidRef<'a>>,
    order: ArchiveOrder,
    scan_limit: ScanLimit,
    render: &'a V,
}

impl<T: ArchiveReads, V> Source<'_, T, V> {
    /// Adds the matching entries of `spans` until the page is full or the query has examined enough.
    async fn fill<A: ChunkAllocator>(
        &self,
        page: &mut Page<'_, A>,
        spans: impl IntoIterator<Item = Span>,
    ) -> Result<End, HandlerError>
    where
        V: Render<A>,
    {
        let peer = self.with.map(|with| with.bare().as_str());
        let full = self
            .with
            .filter(|with| with.is_full())
            .map(|with| with.as_str());
        let read_entries = match full {
            Some(_) => SCAN_ENTRIES,
            None => NonZeroUsize::new(page.limit()).unwrap_or(NonZeroUsize::MIN),
        };
        let mut stored = ArchivePage::default();
        let (mut entries, mut bytes) = (self.scan_limit.entries.get(), self.scan_limit.bytes.get());
        let mut last_examined = None;
        for (mut from, mut through) in spans {
            loop {
                let (Some(limit), Some(max_bytes)) = (
                    NonZeroUsize::new(entries.min(read_entries.get())),
                    NonZeroUsize::new(bytes.min(REPLAY_PAGE_BYTES.get())),
                ) else {
                    return Ok(End::Limit(last_examined));
                };
                let range = ArchiveRange {
                    from,
                    through,
                    peer,
                };
                stored = self
                    .reads
                    .archive_page(self.archive, range, self.order, limit, max_bytes, stored)
                    .await
                    .map_err(storage_error)?;
                entries = entries.saturating_sub(stored.read_len());
                bytes = bytes.saturating_sub(stored.byte_len());
                last_examined = stored.resume_after().map(|last| last.id);
                for (header, record) in stored.iter() {
                    let (meta, payload) = record
                        .split_at_checked(header.meta_len.into())
                        .ok_or(StanzaErrorCondition::InternalServerError)?;
                    if full.is_some_and(|full| !self.render.matches(meta, full)) {
                        continue;
                    }
                    if !page.add(header.id, meta, payload, self.render).await? {
                        return Ok(End::Full);
                    }
                }
                if stored.is_complete() {
                    break;
                }
                // Without a filter on the read entries, the limits of the read are those of the page.
                let Some(last) = stored.resume_after().filter(|_| full.is_some()) else {
                    return Ok(End::Full);
                };
                // The range has another entry beyond this one, so it does not become empty.
                match self.order {
                    ArchiveOrder::OldestFirst => from = last.id.position() + 1,
                    ArchiveOrder::NewestFirst => through = last.id.position() - 1,
                }
            }
        }
        Ok(End::Complete)
    }
}

/// The IDs and the times of the oldest and the newest entry. Empty for an archive without entries.
pub(crate) async fn metadata<A: ChunkAllocator, T: ArchiveReads>(
    reads: &T,
    scope: &Scope<'_>,
    arena: &mut Arena<A>,
) -> Result<Element, HandlerError> {
    let bounds = reads
        .archive_bounds(scope.archive.as_str(), scope.oldest)
        .await
        .map_err(storage_error)?;
    metadata_in(bounds, arena).map_err(build_error)
}

fn metadata_in<A: ChunkAllocator>(
    bounds: Option<(ArchiveId, ArchiveId)>,
    arena: &mut Arena<A>,
) -> Result<Element, BuildError> {
    let mut ends = [None, None];
    if let Some((first, last)) = bounds {
        for (slot, (name, id)) in ends.iter_mut().zip([("start", first), ("end", last)]) {
            let end = Element::builder_in(name, NAMESPACE, arena)?
                .attribute("id", "", id_text(id, &mut [0; ARCHIVE_ID_BYTES])?)?
                .attribute(
                    "timestamp",
                    "",
                    entry_stamp(id, &mut [0; MILLIS_STAMP_BYTES])?,
                )?
                .build()?;
            *slot = Some(end);
        }
    }
    let mut metadata = Element::builder_in("metadata", NAMESPACE, arena)?;
    for end in ends.into_iter().flatten() {
        metadata = metadata.child(end)?;
    }
    metadata.build()
}

fn entry_stamp(id: ArchiveId, into: &mut [u8; MILLIS_STAMP_BYTES]) -> Result<&str, BuildError> {
    stamp_millis(id.unix_ms(), into).map_err(|_| BuildError::InvalidText)
}

fn build_error(_: BuildError) -> HandlerError {
    StanzaErrorCondition::InternalServerError.into()
}

fn storage_error(error: ArchiveError) -> HandlerError {
    let condition = StanzaErrorCondition::InternalServerError;
    match error {
        ArchiveError::InvalidName => condition.into(),
        ArchiveError::Storage(error) => HandlerError::Internal {
            condition,
            failure: Failure {
                kind: FailureKind::Storage(error.kind()),
                operation: "archive_query",
            },
        },
    }
}
