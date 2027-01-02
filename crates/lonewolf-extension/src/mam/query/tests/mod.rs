// SPDX-License-Identifier: Apache-2.0

mod access;
mod answers;
mod examined;
mod filters;
mod limits;
mod paging;
mod refusals;
mod retention;

use std::error::Error;
use std::num::NonZeroUsize;
use std::time::{Duration, Instant};

use futures_executor::block_on;
use lonewolf_storage::Storage;
use lonewolf_storage::archive::{ArchiveAppend, NewArchiveEntry};
use lonewolf_util::arena::{Arena, ArenaConfig, ChunkAllocator, GlobalChunkAllocator};
use lonewolf_xmpp::jid::Jid;
use lonewolf_xmpp::parser::{Parsed, ParserConfig, parse_element};
use lonewolf_xmpp::stanza::{Element, StanzaErrorCondition, rsm};

use super::{Answer, MAX_EXAMINED_ENTRIES, NAMESPACE, Scope, metadata, parse, run};
use crate::archive::ArchiveId;
use crate::delivery::HandlerError;
use crate::mam::entry::AccountRenderer;
use crate::mam::tests::{JULIET, Rig};
use crate::tests::from_stream;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const BALCONY: &str = "juliet@capulet.example/balcony";
const ROMEO: &str = "romeo@montague.example";
const ORCHARD: &str = "romeo@montague.example/orchard";
/// 2010-07-10T23:08:25Z in milliseconds.
const START: u64 = 1_278_803_305_000;

fn chat(from: &str, to: &str, body: &str) -> String {
    format!("<message from='{from}' to='{to}' type='chat'><body>{body}</body></message>")
}

fn paging(content: &str) -> String {
    format!("<set xmlns='{}'>{content}</set>", rsm::NAMESPACE)
}

fn field(var: &str, values: &[&str]) -> String {
    let values: String = values
        .iter()
        .map(|value| format!("<value>{value}</value>"))
        .collect();
    format!("<field var='{var}'>{values}</field>")
}

fn filter(fields: &str) -> String {
    format!(
        "<x xmlns='jabber:x:data' type='submit'>{}{fields}</x>",
        field("FORM_TYPE", &[NAMESPACE])
    )
}

fn texts(ids: &[ArchiveId]) -> Vec<String> {
    ids.iter().map(ToString::to_string).collect()
}

fn element(xml: &str) -> TestResult<Parsed<Element, GlobalChunkAllocator>> {
    let config = ParserConfig {
        max_stanza_bytes: NonZeroUsize::MAX,
        arena: ArenaConfig::default(),
    };
    Ok(block_on(parse_element(
        xml.as_bytes(),
        config,
        GlobalChunkAllocator,
    ))?)
}

/// What the requester of one page gets.
#[derive(Debug)]
struct Page {
    results: Vec<String>,
    ids: Vec<String>,
    fin: String,
    first: Option<String>,
    last: Option<String>,
    complete: bool,
    arena_bytes: usize,
}

impl Page {
    fn read<A: ChunkAllocator>(answer: &Answer, arena: &Arena<A>) -> TestResult<Self> {
        let (mut results, mut ids) = (Vec::new(), Vec::new());
        for stanza in &answer.results {
            let view = stanza.resolve(arena)?;
            let mut xml = String::new();
            view.write_xml(&mut xml)?;
            results.push(xml);
            let result = view.child("result", NAMESPACE)?.ok_or("no result")?;
            ids.push(result.attribute("id", "")?.ok_or("no ID")?.to_owned());
        }
        let mut xml = String::new();
        let fin = answer.fin.resolve(arena)?;
        fin.write_xml(&mut xml)?;
        let set = fin.child("set", rsm::NAMESPACE)?.ok_or("no set")?;
        let end = |name| -> TestResult<Option<String>> {
            let Some(end) = set.child(name, rsm::NAMESPACE)? else {
                return Ok(None);
            };
            Ok(end.text()?.map(ToOwned::to_owned))
        };
        Ok(Self {
            results,
            ids,
            fin: xml,
            first: end("first")?,
            last: end("last")?,
            complete: match fin.attribute("complete", "")? {
                None => false,
                Some("true") => true,
                Some(other) => return Err(other.into()),
            },
            arena_bytes: arena.stats().reserved_bytes,
        })
    }
}

/// What a scope allows besides the archive that it names.
#[derive(Clone, Copy)]
struct Allowed {
    oldest: u64,
    with: bool,
    groupchat_field: bool,
    examined: NonZeroUsize,
    time: Duration,
}

/// Longer than any test, so that a slow machine does not end a page earlier.
const NO_HURRY: Duration = Duration::from_secs(3_600);

const EVERYTHING: Allowed = Allowed {
    oldest: 0,
    with: true,
    groupchat_field: true,
    examined: MAX_EXAMINED_ENTRIES,
    time: NO_HURRY,
};

struct Archive {
    rig: Rig,
}

impl Archive {
    fn new() -> TestResult<Self> {
        Ok(Self { rig: Rig::new()? })
    }

    /// Stores each message in Juliet's archive at its time in microseconds.
    fn store(
        &self,
        messages: impl IntoIterator<Item = (u64, String)>,
    ) -> TestResult<Vec<ArchiveId>> {
        let mut entries = Vec::new();
        for (received_at, xml) in messages {
            let prepared = self.rig.prepare(&from_stream("jabber:client", &xml))?;
            let (_, entry) = prepared
                .into_iter()
                .find(|(owner, _)| owner.as_str() == JULIET)
                .ok_or("no entry of Juliet")?;
            entries.push(NewArchiveEntry {
                received_at,
                ..entry
            });
        }
        self.append(entries)
    }

    fn append(&self, entries: Vec<NewArchiveEntry>) -> TestResult<Vec<ArchiveId>> {
        block_on(self.rig.storage.append_archive(entries))
            .map_err(|error| format!("{error:?}"))?
            .into_iter()
            .map(|outcome| match outcome {
                ArchiveAppend::Stored { id, .. } => Ok(id),
                other => Err(format!("{other:?}").into()),
            })
            .collect()
    }

    /// Stores `count` messages from Romeo, one each second.
    fn fill(&self, count: u64) -> TestResult<Vec<String>> {
        let messages = (0..count).map(|index| {
            let at = (START + index * 1_000) * 1_000;
            (at, chat(ORCHARD, JULIET, &format!("Message {index}")))
        });
        Ok(texts(&self.store(messages)?))
    }

    fn answer(
        &self,
        allowed: Allowed,
        attributes: &str,
        content: &str,
    ) -> TestResult<Result<Page, HandlerError>> {
        let xml = format!("<query xmlns='{NAMESPACE}'{attributes}>{content}</query>");
        let request = element(&xml)?;
        let request = request.value().resolve(request.arena())?;
        let mut names = Arena::<GlobalChunkAllocator>::try_new(ArenaConfig::default())?;
        let query = match parse(&request, &mut names) {
            Ok(query) => query,
            Err(error) => return Ok(Err(error)),
        };
        let mut arena = Arena::<GlobalChunkAllocator>::try_new(ArenaConfig::default())?;
        let archive = Jid::parse_in(JULIET, &mut arena)?;
        let requester = Jid::parse_in(BALCONY, &mut arena)?;
        let addresses = arena.freeze();
        let scope = Scope {
            archive: archive.resolve(&addresses)?,
            oldest: allowed.oldest,
            with_allowed: allowed.with,
            groupchat_field: allowed.groupchat_field,
            max_examined: allowed.examined,
            deadline: Instant::now() + allowed.time,
        };
        let requester = requester.resolve(&addresses)?;
        let mut response = Arena::<GlobalChunkAllocator>::try_new(ArenaConfig::default())?;
        let answer = block_on(async {
            let read = self.rig.storage.begin_read().await?;
            let render = &AccountRenderer;
            Ok::<_, Box<dyn Error>>(
                run(&read, &scope, &query, requester, render, &mut response).await,
            )
        })?;
        Ok(match answer {
            Ok(answer) => Ok(Page::read(&answer, &response)?),
            Err(error) => Err(error),
        })
    }

    fn page(&self, content: &str) -> TestResult<Page> {
        self.answer(EVERYTHING, "", content)?
            .map_err(|error| format!("{error:?}").into())
    }

    fn refusal(&self, content: &str) -> TestResult<StanzaErrorCondition> {
        self.refusal_in(EVERYTHING, "", content)
    }

    fn refusal_in(
        &self,
        allowed: Allowed,
        attributes: &str,
        content: &str,
    ) -> TestResult<StanzaErrorCondition> {
        match self.answer(allowed, attributes, content)? {
            Ok(page) => Err(format!("answered with {page:?}").into()),
            Err(error) => Ok(error.condition()),
        }
    }

    fn metadata(&self, oldest: u64) -> TestResult<String> {
        let mut arena = Arena::<GlobalChunkAllocator>::try_new(ArenaConfig::default())?;
        let archive = Jid::parse_in(JULIET, &mut arena)?;
        let scope = Scope {
            archive: archive.resolve(&arena)?,
            oldest,
            with_allowed: true,
            groupchat_field: true,
            max_examined: MAX_EXAMINED_ENTRIES,
            deadline: Instant::now(),
        };
        let mut response = Arena::<GlobalChunkAllocator>::try_new(ArenaConfig::default())?;
        let element = block_on(async {
            let read = self.rig.storage.begin_read().await?;
            metadata(&read, &scope, &mut response)
                .await
                .map_err(|error| Box::<dyn Error>::from(format!("{error:?}")))
        })?;
        let mut xml = String::new();
        element.resolve(&response)?.write_xml(&mut xml)?;
        Ok(xml)
    }
}
