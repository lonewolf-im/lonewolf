// SPDX-License-Identifier: Apache-2.0

use lonewolf_storage::archive::ArchiveOrder;
use lonewolf_util::arena::{Arena, ChunkAllocator, GlobalChunkAllocator};
use lonewolf_util::core_dispatcher::yield_to_input;
use lonewolf_xmpp::jid::{Jid, JidRef};
use lonewolf_xmpp::parser::Parsed;
use lonewolf_xmpp::stanza::{
    BuildError, CLIENT_NAMESPACE, Element, MessageType, Stanza, StanzaErrorCondition,
    StanzaNamespace, StanzaType, forwarding, rsm,
};

use super::{Answer, NAMESPACE, Render, build_error, entry_stamp};
use crate::REPLAY_PAGE_BYTES;
use crate::archive::{ARCHIVE_ID_BYTES, ArchiveId, id_text};
use crate::delivery::HandlerError;
use crate::detached::{self, Unreadable};
use crate::mam::entry::MAX_PAYLOAD_BYTES;
use crate::retained::PAUSE_BYTES;
use crate::time::MILLIS_STAMP_BYTES;

const DELAY_NAMESPACE: &str = "urn:xmpp:delay";
/// A page ends before its stored messages take more memory than this, because a short text can grow into a large tree.
/// The rest of the 8 MiB of the response arena is for the results around them and for the reply.
pub(super) const MAX_RESULT_BYTES: usize = 6 * 1_048_576;

type Content = Parsed<Element, GlobalChunkAllocator>;

/// Why a page has no more results.
#[derive(Clone, Copy, Debug)]
pub(super) enum End {
    /// No other entry matches in the direction of the page.
    Complete,
    Full,
    /// Holds the last entry that the query examined. Entries beyond it can match.
    Limit(Option<ArchiveId>),
}

/// Builds the results of one page in the order in which the entries are read.
pub(super) struct Page<'a, A: ChunkAllocator> {
    archive: Jid,
    requester: Jid,
    query_id: Option<&'a str>,
    limit: usize,
    results: Vec<Stanza>,
    ends: Option<(ArchiveId, ArchiveId)>,
    payload_bytes: usize,
    /// Payload bytes handled since the other tasks of the worker ran.
    held_bytes: usize,
    unreadable: bool,
    oversized: bool,
    arena: &'a mut Arena<A>,
}

impl<'a, A: ChunkAllocator> Page<'a, A> {
    pub(super) fn new(
        archive: JidRef<'_>,
        requester: JidRef<'_>,
        query_id: Option<&'a str>,
        limit: usize,
        arena: &'a mut Arena<A>,
    ) -> Result<Self, HandlerError> {
        let address = |jid: JidRef<'_>, arena: &mut Arena<A>| {
            jid.clone_in(arena)
                .map_err(|error| build_error(error.into()))
        };
        Ok(Self {
            archive: address(archive, arena)?,
            requester: address(requester, arena)?,
            query_id,
            limit,
            results: Vec::new(),
            ends: None,
            payload_bytes: 0,
            held_bytes: 0,
            unreadable: false,
            oversized: false,
            arena,
        })
    }

    pub(super) fn limit(&self) -> usize {
        self.limit
    }

    /// Adds a result for the entry, or returns false when the page is full.
    ///
    /// An entry whose content cannot be sent gives a message without content, because a client cannot page past an
    /// entry that it does not get.
    pub(super) async fn add<V: Render<A>>(
        &mut self,
        id: ArchiveId,
        meta: &[u8],
        payload: &[u8],
        render: &V,
    ) -> Result<bool, HandlerError> {
        let payload_bytes = self.payload_bytes.saturating_add(payload.len());
        if self.results.len() == self.limit
            || (!self.results.is_empty() && payload_bytes > REPLAY_PAGE_BYTES.get())
        {
            return Ok(false);
        }
        self.pace(payload.len()).await;
        let mut content = self.content(payload).await?;
        if let Some(parsed) = &content
            && !self.has_room(parsed.arena().stats().reserved_bytes)
        {
            if !self.results.is_empty() {
                return Ok(false);
            }
            self.oversized = true;
            content = None;
        }
        self.pace(payload.len()).await;
        let result = match self.result(id, meta, content.as_ref(), render) {
            Err(error) if content.is_some() && error.exceeds_stanza_limit() => {
                self.oversized = true;
                self.result(id, meta, None, render)
            }
            result => result,
        };
        self.results.push(result.map_err(build_error)?);
        self.payload_bytes = payload_bytes;
        self.ends = Some((self.ends.map_or(id, |(first, _)| first), id));
        Ok(true)
    }

    fn has_room(&self, bytes: usize) -> bool {
        self.arena.stats().reserved_bytes.saturating_add(bytes) <= MAX_RESULT_BYTES
    }

    /// Lets the other tasks of the worker run before a step that would hold it for too long.
    async fn pace(&mut self, bytes: usize) {
        self.held_bytes += bytes;
        if self.held_bytes > PAUSE_BYTES {
            self.held_bytes = bytes;
            yield_to_input().await;
        }
    }

    /// The stored document, or `None` when it cannot be read.
    async fn content(&mut self, payload: &[u8]) -> Result<Option<Content>, HandlerError> {
        let parsed = match std::str::from_utf8(payload) {
            Ok(document) => detached::parse(document, MAX_PAYLOAD_BYTES).await,
            Err(_) => Err(Unreadable::Corrupt),
        };
        let content = readable(parsed)?;
        self.unreadable |= content.is_none();
        Ok(content)
    }

    fn result<V: Render<A>>(
        &mut self,
        id: ArchiveId,
        meta: &[u8],
        content: Option<&Content>,
        render: &V,
    ) -> Result<Stanza, BuildError> {
        let arena = &mut *self.arena;
        let content = content
            .map(|content| content.value().resolve(content.arena()))
            .transpose()?;
        let message = match render.message(meta, content.as_ref(), arena)? {
            Some(message) => message,
            None => {
                self.unreadable = true;
                Element::builder_in("message", CLIENT_NAMESPACE, arena)?.build()?
            }
        };
        let delay = Element::builder_in("delay", DELAY_NAMESPACE, arena)?
            .attribute("stamp", "", entry_stamp(id, &mut [0; MILLIS_STAMP_BYTES])?)?
            .build()?;
        let forwarded = forwarding::build_in(message, Some(delay), arena)?;
        let mut result = Element::builder_in("result", NAMESPACE, arena)?.attribute(
            "id",
            "",
            id_text(id, &mut [0; ARCHIVE_ID_BYTES])?,
        )?;
        if let Some(query_id) = self.query_id {
            result = result.attribute("queryid", "", query_id)?;
        }
        let result = result.child(forwarded)?.build()?;
        Stanza::builder_in(
            StanzaType::Message(MessageType::Normal),
            StanzaNamespace::Client,
            arena,
        )
        .from(Some(self.archive))?
        .to(Some(self.requester))?
        .child(result)?
        .build()
    }

    pub(super) fn finish(
        mut self,
        end: End,
        order: ArchiveOrder,
        flipped: bool,
    ) -> Result<Answer, HandlerError> {
        let newest_first = order == ArchiveOrder::NewestFirst;
        if newest_first != flipped {
            self.results.reverse();
        }
        // Without a result, the client can only go on from the last entry that did not match.
        let examined = match end {
            End::Limit(examined) => examined.map(|id| (id, id)),
            End::Complete | End::Full => None,
        };
        let ends = self.ends.or(examined).map(|(first, last)| {
            if newest_first {
                (last, first)
            } else {
                (first, last)
            }
        });
        if self.unreadable || self.oversized {
            let archive = self.archive.resolve(self.arena);
            let archive = archive.map_err(|error| build_error(error.into()))?;
            if self.unreadable {
                tracing::error!(
                    archive_jid = ?archive.as_str(),
                    operation = "archive_query",
                    outcome = "unreadable",
                    "archive entry sent without content"
                );
            }
            if self.oversized {
                tracing::debug!(
                    archive_jid = ?archive.as_str(),
                    operation = "archive_query",
                    outcome = "oversized",
                    "archive entry sent without content"
                );
            }
        }
        let complete = matches!(end, End::Complete);
        let fin = fin(ends, complete, self.arena).map_err(build_error)?;
        Ok(Answer {
            results: self.results,
            fin,
        })
    }
}

/// Keeps a damaged document apart from one that the server can read once it has memory again.
pub(super) fn readable<T>(parsed: Result<T, Unreadable>) -> Result<Option<T>, HandlerError> {
    match parsed {
        Ok(content) => Ok(Some(content)),
        Err(Unreadable::Corrupt) => Ok(None),
        Err(Unreadable::Overloaded) => Err(StanzaErrorCondition::InternalServerError.into()),
    }
}

fn fin<A: ChunkAllocator>(
    ends: Option<(ArchiveId, ArchiveId)>,
    complete: bool,
    arena: &mut Arena<A>,
) -> Result<Element, BuildError> {
    let (mut first, mut last) = ([0; ARCHIVE_ID_BYTES], [0; ARCHIVE_ID_BYTES]);
    let page = match ends {
        Some(ends) => Some(rsm::Page {
            first: id_text(ends.0, &mut first)?,
            index: None,
            last: id_text(ends.1, &mut last)?,
        }),
        None => None,
    };
    let set = rsm::Reply { page, count: None }.build_in(arena)?;
    let mut fin = Element::builder_in("fin", NAMESPACE, arena)?;
    if complete {
        fin = fin.attribute("complete", "", "true")?;
    }
    fin.child(set)?.build()
}
