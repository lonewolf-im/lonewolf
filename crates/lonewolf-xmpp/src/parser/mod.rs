// SPDX-License-Identifier: Apache-2.0

//! Parses UTF-8 XML 1.0 with XMPP restrictions and bounded event sizes.
//!
//! Each parsed value owns a separate arena and can outlive the parser.

use std::fmt;
use std::num::NonZeroUsize;
use std::pin::Pin;

use compio_io::compat::AsyncReadStream;
use lonewolf_util::arena::{Arena, ArenaConfig, ChunkAllocator};
use quick_xml::events::{BytesDecl, BytesStart, Event};
use quick_xml::name::NamespaceResolver;
use quick_xml::reader::Reader;
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt};
use tokio_util::compat::{Compat, FuturesAsyncReadCompatExt};

use crate::stanza::incoming::{Completed, Frame};
use crate::stanza::{
    BuildError, Element, MAX_ELEMENT_DEPTH, MAX_ELEMENT_NODES, RejectedStanza, STREAM_NAMESPACE,
    Stanza, XML_NAMESPACE, xml,
};

mod input;
mod names;

use input::{InputLimit, LimitedReader};

/// Applies separately to the XML declaration, stream header, and stream footer.
pub const MAX_STREAM_HEADER_BYTES: usize = 16 * 1024;
/// Includes namespace declarations in the per-element count.
pub const MAX_ATTRIBUTES_PER_ELEMENT: usize = 256;
/// Counts the namespace declarations in scope at once, including those on the stream header.
///
/// Peer streams parse at this limit.
pub const MAX_NAMESPACE_BINDINGS: usize = 64;
/// Counts the declarations of a stream header, which a stanza's declarations come on top of.
pub const STREAM_HEADER_NAMESPACE_BINDINGS: usize = 2;
/// Leaves room for what the writer adds to an accepted stanza.
///
/// A stanza root repeats the stream header declarations, and the server adds nested elements such as
/// a delay or stanza ID and the wrappers of a forwarded copy.
pub const NAMESPACE_BINDING_MARGIN: usize = 8;
/// The limit for stanzas that clients send, so that their serialized form parses again.
pub const INGRESS_NAMESPACE_BINDINGS: usize = MAX_NAMESPACE_BINDINGS - NAMESPACE_BINDING_MARGIN;
/// The limit for component streams, since a component adds elements to what it echoes.
pub const COMPONENT_NAMESPACE_BINDINGS: usize = MAX_NAMESPACE_BINDINGS + NAMESPACE_BINDING_MARGIN;
/// The limit for records and documents read from storage, which earlier versions wrote with up to
/// 128 declarations in scope.
pub const STORED_NAMESPACE_BINDINGS: usize = 128;

const _: () = assert!(
    COMPONENT_NAMESPACE_BINDINGS + NAMESPACE_BINDING_MARGIN <= STORED_NAMESPACE_BINDINGS,
    "every accepted stanza must read back from storage with what the server adds to it"
);

const MAX_RETAINED_BUFFER_BYTES: usize = 65_536;
const RETAINED_BUFFER_RESERVE_BYTES: usize = 4_096;

#[derive(Clone, Copy, Debug)]
pub struct ParserConfig {
    /// Counts wire bytes per top-level element, including markup.
    /// Excludes stream whitespace; standalone documents include surrounding whitespace.
    pub max_stanza_bytes: NonZeroUsize,
    /// Applies per parsed value, excluding parser scratch buffers.
    pub arena: ArenaConfig,
}

impl ParserConfig {
    /// Derives the arena budget from the stanza size limit.
    ///
    /// A stanza gets [`ARENA_BYTES_PER_STANZA_BYTE`] arena bytes per wire byte of the limit,
    /// between [`MIN_ARENA_BYTES`] and the default arena budget. Ordinary element-heavy
    /// stanzas use up to about 27 arena bytes per wire byte, such as a block list of short JIDs.
    pub fn for_stanza_limit(max_stanza_bytes: NonZeroUsize) -> Self {
        let default = ArenaConfig::default();
        let budget = max_stanza_bytes
            .get()
            .saturating_mul(ARENA_BYTES_PER_STANZA_BYTE)
            .clamp(MIN_ARENA_BYTES, default.max_reserved_bytes.get());
        Self {
            max_stanza_bytes,
            arena: ArenaConfig {
                max_reserved_bytes: NonZeroUsize::new(budget).unwrap_or(default.max_reserved_bytes),
                ..default
            },
        }
    }
}

/// Arena bytes allowed per byte of the stanza size limit.
pub const ARENA_BYTES_PER_STANZA_BYTE: usize = 32;
/// The smallest arena budget, so tiny stanza limits still parse ordinary stanzas.
pub const MIN_ARENA_BYTES: usize = 256 * 1024;

pub struct Parsed<T, A: ChunkAllocator> {
    value: T,
    arena: Arena<A>,
    explicit_attributes: bool,
}

impl<T: Copy, A: ChunkAllocator> Parsed<T, A> {
    pub fn value(&self) -> T {
        self.value
    }

    pub fn arena(&self) -> &Arena<A> {
        &self.arena
    }

    /// Excludes namespace declarations and attributes inherited from the stream.
    pub fn has_explicit_attributes(&self) -> bool {
        self.explicit_attributes
    }

    pub fn into_parts(self) -> (T, Arena<A>) {
        (self.value, self.arena)
    }
}

pub enum StreamEvent<A: ChunkAllocator> {
    StreamStart {
        header: Parsed<Element, A>,
        content_namespace: String,
        extra_header_namespaces: bool,
    },
    Stanza(Parsed<Stanza, A>),
    RejectedStanza(Parsed<RejectedStanza, A>),
    Element(Parsed<Element, A>),
    StreamEnd,
}

#[derive(Debug)]
pub enum ParseError {
    Xml(quick_xml::Error),
    Build(BuildError),
    SizeLimitExceeded { limit: usize },
    TooManyAttributes,
    InvalidXml,
    NotWellFormed,
    InvalidNamespace,
    BadNamespacePrefix,
    UnboundNamespacePrefix,
    UnsupportedEncoding,
    RestrictedXml,
    UnexpectedEvent,
    UnexpectedEof,
    ParserFailed,
}

impl ParseError {
    /// Reports input that declares too many namespaces or nests them too deeply.
    pub fn exceeds_namespace_limit(&self) -> bool {
        matches!(
            self,
            Self::Xml(quick_xml::Error::Namespace(
                quick_xml::name::NamespaceError::TooManyBindings(_)
                    | quick_xml::name::NamespaceError::TooDeeplyNested(_)
            ))
        )
    }

    pub fn is_transport_error(&self) -> bool {
        matches!(self, Self::Xml(quick_xml::Error::Io(_)))
    }
}

fn namespace_resolver(limit: usize) -> NamespaceResolver {
    let mut resolver = NamespaceResolver::default();
    resolver.set_max_namespace_bindings(limit);
    resolver
}

pub struct XmppParser<R, A: ChunkAllocator> {
    reader: Reader<LimitedReader<R>>,
    namespaces: NamespaceResolver,
    max_namespace_bindings: usize,
    config: ParserConfig,
    allocator: A,
    scratch: Vec<u8>,
    text: String,
    frames: Vec<Frame>,
    chain_lengths: Vec<usize>,
    /// Counts the open frames, from the root down, that form the stanza's run of stanza-namespace elements.
    run_depth: usize,
    reject_prefixed_content: bool,
    accept_foreign_children: bool,
    stream_lang: String,
    stream_space: Option<String>,
    root_explicit_attributes: bool,
    phase: Phase,
    failed: bool,
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum Phase {
    Initial,
    Open,
    Closed,
}

/// Parses one standalone element without inherited stream context.
///
/// The returned value owns its arena and can outlive `xml`.
/// The byte limit includes surrounding XML whitespace.
///
/// # Errors
///
/// Returns [`ParseError::UnexpectedEvent`] for extra content or a stanza or stream root.
/// Empty input returns [`ParseError::UnexpectedEof`].
pub async fn parse_element<A: ChunkAllocator + Clone>(
    xml: &[u8],
    config: ParserConfig,
    allocator: A,
) -> Result<Parsed<Element, A>, ParseError> {
    parse_single_element(xml, config, allocator, MAX_NAMESPACE_BINDINGS).await
}

/// Parses a standalone element like [`parse_element`] with [`STORED_NAMESPACE_BINDINGS`] declarations in scope.
///
/// # Errors
///
/// Returns the same errors as [`parse_element`].
pub async fn parse_stored_document<A: ChunkAllocator + Clone>(
    xml: &[u8],
    config: ParserConfig,
    allocator: A,
) -> Result<Parsed<Element, A>, ParseError> {
    parse_single_element(xml, config, allocator, STORED_NAMESPACE_BINDINGS).await
}

async fn parse_single_element<A: ChunkAllocator + Clone>(
    xml: &[u8],
    config: ParserConfig,
    allocator: A,
    namespace_limit: usize,
) -> Result<Parsed<Element, A>, ParseError> {
    if xml.len() > config.max_stanza_bytes.get() {
        return Err(ParseError::SizeLimitExceeded {
            limit: config.max_stanza_bytes.get(),
        });
    }
    let mut parser = XmppParser::single_element(xml, config, allocator, namespace_limit);
    let Some(StreamEvent::Element(element)) = parser.next_event().await? else {
        return Err(ParseError::UnexpectedEvent);
    };
    if !parser
        .into_inner()
        .iter()
        .copied()
        .all(input::is_whitespace)
    {
        return Err(ParseError::UnexpectedEvent);
    }
    Ok(element)
}

/// Retains receive buffers and runs on the caller's executor.
pub fn compio_reader<R: compio_io::AsyncRead + Unpin + 'static>(
    reader: Pin<&mut AsyncReadStream<R>>,
) -> Compat<Pin<&mut AsyncReadStream<R>>> {
    reader.compat()
}

impl<R, A: ChunkAllocator> XmppParser<R, A> {
    pub fn new(reader: R, config: ParserConfig, allocator: A) -> Self {
        Self {
            reader: Reader::from_reader(LimitedReader::new(reader, MAX_STREAM_HEADER_BYTES)),
            namespaces: namespace_resolver(MAX_NAMESPACE_BINDINGS),
            max_namespace_bindings: MAX_NAMESPACE_BINDINGS,
            config,
            allocator,
            scratch: Vec::new(),
            text: String::new(),
            frames: Vec::new(),
            chain_lengths: Vec::new(),
            run_depth: 0,
            reject_prefixed_content: false,
            accept_foreign_children: false,
            stream_lang: String::new(),
            stream_space: None,
            root_explicit_attributes: false,
            phase: Phase::Initial,
            failed: false,
        }
    }

    /// Limits the namespace declarations in scope to `limit`, which cannot exceed [`STORED_NAMESPACE_BINDINGS`].
    #[must_use]
    pub fn with_namespace_limit(self, limit: usize) -> Self {
        self.with_binding_limit(limit.min(STORED_NAMESPACE_BINDINGS))
    }

    /// Rejects a stanza whose content uses a prefixed stanza namespace instead of failing the stream.
    #[must_use]
    pub fn reject_prefixed_content_per_stanza(mut self) -> Self {
        self.reject_prefixed_content = true;
        self
    }

    /// Accepts a stanza with a child in another stanza namespace, as earlier versions stored them.
    ///
    /// Such a child can gain a meaning on another stream after every check, so peer input must not use this.
    #[must_use]
    pub fn accept_foreign_children(mut self) -> Self {
        self.accept_foreign_children = true;
        self
    }

    fn with_binding_limit(mut self, limit: usize) -> Self {
        self.max_namespace_bindings = limit;
        self.namespaces.set_max_namespace_bindings(limit);
        self
    }

    fn single_element(
        reader: R,
        config: ParserConfig,
        allocator: A,
        namespace_limit: usize,
    ) -> Self {
        let mut parser = Self::new(reader, config, allocator).with_binding_limit(namespace_limit);
        parser.phase = Phase::Open;
        parser.reader.get_mut().reset(config.max_stanza_bytes.get());
        parser
    }

    /// Resets stream context while preserving unread transport bytes.
    ///
    /// Requires an open stream between completed events.
    ///
    /// # Errors
    ///
    /// Returns [`ParseError::ParserFailed`] after a failed or cancelled read.
    /// Returns [`ParseError::UnexpectedEvent`] if the stream is not open.
    pub fn restart(self) -> Result<Self, ParseError> {
        self.try_restart().map_err(|(_, error)| error)
    }

    /// Returns the unchanged parser if its stream cannot restart.
    #[expect(
        clippy::result_large_err,
        reason = "Failures retain the parser without allocating."
    )]
    pub fn try_restart(mut self) -> Result<Self, (Self, ParseError)> {
        if self.failed {
            return Err((self, ParseError::ParserFailed));
        }
        if self.phase != Phase::Open {
            return Err((self, ParseError::UnexpectedEvent));
        }
        let mut input = self.reader.into_inner();
        input.reset(MAX_STREAM_HEADER_BYTES);
        self.reader = Reader::from_reader(input);
        self.namespaces = namespace_resolver(self.max_namespace_bindings);
        self.stream_lang.clear();
        self.stream_space = None;
        self.root_explicit_attributes = false;
        self.phase = Phase::Initial;
        Ok(self)
    }

    /// Preserves buffered transport bytes beyond the last completed event.
    pub fn into_inner(self) -> R {
        self.reader.into_inner().inner
    }
}

impl<R: AsyncBufRead + Unpin, A: ChunkAllocator + Clone> XmppParser<R, A> {
    /// Returns `None` only after [`StreamEvent::StreamEnd`].
    ///
    /// Completed stanza-envelope errors yield [`StreamEvent::RejectedStanza`]. So does a child in another
    /// stanza namespace, unless that is `jabber:client` and the child is not an `error`, and so does
    /// prefixed stanza-namespace content when it is rejected per stanza.
    /// An error or cancellation after the first poll makes the parser unusable.
    /// The incomplete event's arena is dropped in either case.
    ///
    /// # Errors
    ///
    /// Returns [`ParseError::ParserFailed`] after a failed or cancelled read.
    /// Input violations return the matching [`ParseError`] variant;
    /// transport errors use [`ParseError::Xml`], and arena or XML tree construction
    /// failures use [`ParseError::Build`]. EOF before the stream footer returns
    /// [`ParseError::UnexpectedEof`].
    pub async fn next_event(&mut self) -> Result<Option<StreamEvent<A>>, ParseError> {
        if self.failed {
            return Err(ParseError::ParserFailed);
        }
        if self.phase == Phase::Closed {
            return Ok(None);
        }
        // Cancellation skips cleanup below, so failure must be recorded before awaiting.
        self.failed = true;
        let mut scratch = std::mem::take(&mut self.scratch);
        let result = self.read_next(&mut scratch).await;
        scratch.clear();
        self.scratch = scratch;
        self.text.clear();
        self.frames.clear();
        self.chain_lengths.clear();
        self.run_depth = 0;
        if result.is_ok() {
            if self.scratch.capacity() > MAX_RETAINED_BUFFER_BYTES {
                self.scratch = Vec::with_capacity(RETAINED_BUFFER_RESERVE_BYTES);
            }
            if self.text.capacity() > MAX_RETAINED_BUFFER_BYTES {
                self.text = String::with_capacity(RETAINED_BUFFER_RESERVE_BYTES);
            }
            self.failed = false;
        }
        result.map(Some)
    }

    async fn read_next(&mut self, scratch: &mut Vec<u8>) -> Result<StreamEvent<A>, ParseError> {
        let mut arena = None;
        let mut nodes = 0;
        let mut declaration_seen = false;
        let mut declaration_allowed = false;
        if self.phase == Phase::Initial {
            let input = self.reader.get_mut();
            validate_stream_start(input).await?;
            declaration_allowed = !input.whitespace_skipped;
        }
        loop {
            scratch.clear();
            let event = self.reader.read_event_into_async(scratch).await?;
            match event {
                Event::Decl(declaration) => {
                    if self.phase != Phase::Initial || declaration_seen || !declaration_allowed {
                        return Err(ParseError::NotWellFormed);
                    }
                    validate_declaration(&declaration)?;
                    declaration_seen = true;
                    self.reader.get_mut().reset(MAX_STREAM_HEADER_BYTES);
                }
                Event::Start(ref start) | Event::Empty(ref start) => {
                    let empty = matches!(event, Event::Empty(_));
                    self.flush_text(arena.as_mut(), &mut nodes)?;
                    if self.frames.len() == MAX_ELEMENT_DEPTH {
                        return Err(BuildError::TreeLimitExceeded.into());
                    }
                    count_node(&mut nodes)?;
                    names::push(&mut self.namespaces, start)?;
                    if self.phase == Phase::Initial {
                        let (name, namespace) = names::element(&self.namespaces, start)?;
                        if namespace != STREAM_NAMESPACE {
                            return Err(ParseError::InvalidNamespace);
                        }
                        if empty || name != "stream" {
                            return Err(ParseError::UnexpectedEvent);
                        }
                        let mut header_arena =
                            Arena::try_new_in(self.config.arena, self.allocator.clone())
                                .map_err(BuildError::from)?;
                        let (header, _) = names::frame(
                            &self.namespaces,
                            start,
                            &mut header_arena,
                            names::FrameContext {
                                root: false,
                                stream_lang: "",
                                stream_space: None,
                                parent: None,
                                limit: self.max_namespace_bindings,
                            },
                        )?;
                        let header = header.finish(&mut header_arena, &mut self.text)?;
                        let Completed::Element(value) = header else {
                            return Err(ParseError::UnexpectedEvent);
                        };
                        let content_namespace = names::content_namespace(&self.namespaces)?.into();
                        let explicit_attributes = has_explicit_attributes(start)?;
                        if let Some(lang) = value
                            .resolve(&header_arena)
                            .map_err(BuildError::from)?
                            .attribute("lang", XML_NAMESPACE)
                            .map_err(BuildError::from)?
                        {
                            self.stream_lang.push_str(lang);
                        }
                        self.stream_space = value
                            .resolve(&header_arena)
                            .map_err(BuildError::from)?
                            .attribute("space", XML_NAMESPACE)
                            .map_err(BuildError::from)?
                            .map(str::to_owned);
                        self.phase = Phase::Open;
                        self.reader
                            .get_mut()
                            .reset(self.config.max_stanza_bytes.get());
                        return Ok(StreamEvent::StreamStart {
                            header: Parsed {
                                value,
                                arena: header_arena,
                                explicit_attributes,
                            },
                            content_namespace,
                            extra_header_namespaces: names::has_extra_header_namespaces(
                                &self.namespaces,
                            ),
                        });
                    }
                    let continues_run = self.continues_run(start)?;
                    if self.frames.is_empty() {
                        let (name, namespace) = names::element(&self.namespaces, start)?;
                        if name == "stream" && namespace == STREAM_NAMESPACE {
                            return Err(ParseError::UnexpectedEvent);
                        }
                        self.root_explicit_attributes = has_explicit_attributes(start)?;
                    }
                    if arena.is_none() {
                        arena = Some(
                            Arena::try_new_in(self.config.arena, self.allocator.clone())
                                .map_err(BuildError::from)?,
                        );
                    }
                    let current = arena.as_mut().ok_or(ParseError::UnexpectedEvent)?;
                    let parent = self
                        .frames
                        .last()
                        .zip(self.chain_lengths.last())
                        .map(|(frame, length)| (frame.namespaces(), *length));
                    let (frame, length) = names::frame(
                        &self.namespaces,
                        start,
                        current,
                        names::FrameContext {
                            root: self.frames.is_empty(),
                            stream_lang: &self.stream_lang,
                            stream_space: self.stream_space.as_deref(),
                            parent,
                            limit: self.max_namespace_bindings,
                        },
                    )?;
                    if empty {
                        self.namespaces.pop();
                        if let Some(event) = self.finish_frame(frame, &mut arena)? {
                            return Ok(event);
                        }
                    } else {
                        if continues_run || matches!(frame, Frame::Stanza(_)) {
                            self.run_depth += 1;
                        }
                        self.frames.push(frame);
                        self.chain_lengths.push(length);
                    }
                }
                Event::End(_) => {
                    self.flush_text(arena.as_mut(), &mut nodes)?;
                    self.namespaces.pop();
                    self.chain_lengths.pop();
                    if let Some(frame) = self.frames.pop() {
                        self.run_depth = self.run_depth.min(self.frames.len());
                        if let Some(event) = self.finish_frame(frame, &mut arena)? {
                            return Ok(event);
                        }
                    } else if self.phase == Phase::Open {
                        self.phase = Phase::Closed;
                        return Ok(StreamEvent::StreamEnd);
                    } else {
                        return Err(ParseError::UnexpectedEvent);
                    }
                }
                Event::Text(text) => {
                    if text.contains("]]>") {
                        return Err(ParseError::NotWellFormed);
                    }
                    if self.frames.is_empty() {
                        xml::validate_text(&text).map_err(|_| ParseError::NotWellFormed)?;
                        return Err(ParseError::UnexpectedEvent);
                    }
                    self.text.push_str(&text.xml10_content());
                }
                Event::CData(text) => {
                    if self.frames.is_empty() {
                        xml::validate_text(&text).map_err(|_| ParseError::NotWellFormed)?;
                        return Err(ParseError::UnexpectedEvent);
                    }
                    self.text.push_str(&text.xml10_content());
                }
                Event::GeneralRef(reference) => {
                    let character = reference.resolve_char_ref()?;
                    if character.is_none() {
                        xml::validate_name(&reference, "", false)
                            .map_err(|_| ParseError::NotWellFormed)?;
                    }
                    if self.frames.is_empty() {
                        if let Some(ch) = character {
                            xml::validate_text(ch.encode_utf8(&mut [0; 4]))
                                .map_err(|_| ParseError::NotWellFormed)?;
                        } else if quick_xml::escape::resolve_predefined_entity(&reference).is_none()
                        {
                            return Err(ParseError::RestrictedXml);
                        }
                        return Err(ParseError::UnexpectedEvent);
                    }
                    if let Some(ch) = character {
                        self.text.push(ch);
                    } else {
                        let replacement = quick_xml::escape::resolve_predefined_entity(&reference)
                            .ok_or(ParseError::RestrictedXml)?;
                        self.text.push_str(replacement);
                    }
                }
                Event::Comment(_) | Event::PI(_) | Event::DocType(_) => {
                    return Err(ParseError::RestrictedXml);
                }
                Event::Eof => return Err(ParseError::UnexpectedEof),
            }
        }
    }

    fn flush_text(
        &mut self,
        arena: Option<&mut Arena<A>>,
        nodes: &mut usize,
    ) -> Result<(), ParseError> {
        if self.text.is_empty() {
            return Ok(());
        }
        count_node(nodes)?;
        let frame = self.frames.last_mut().ok_or(ParseError::UnexpectedEvent)?;
        frame
            .text(&self.text, arena.ok_or(ParseError::UnexpectedEvent)?)
            .map_err(|error| {
                if matches!(error, BuildError::InvalidText) {
                    ParseError::NotWellFormed
                } else {
                    error.into()
                }
            })?;
        self.text.clear();
        Ok(())
    }

    /// Reports whether the element's parent is in the stanza's run and the element is in a stanza namespace.
    ///
    /// Such an element with a prefix fails the stream unless the parser rejects it per stanza.
    fn continues_run(&mut self, start: &BytesStart<'_>) -> Result<bool, ParseError> {
        if self.frames.is_empty() || self.run_depth < self.frames.len() {
            return Ok(false);
        }
        let (name, namespace) = names::element(&self.namespaces, start)?;
        if !names::is_stanza_namespace(namespace) {
            return Ok(false);
        }
        if !self.accept_foreign_children
            && let [stanza] = self.frames.as_mut_slice()
        {
            stanza.reject_foreign_child(name, namespace);
        }
        if start.name().prefix().is_some() {
            match self.frames.first_mut() {
                Some(root) if self.reject_prefixed_content => root.reject_prefixed_content(),
                _ => return Err(ParseError::BadNamespacePrefix),
            }
        }
        Ok(true)
    }

    fn finish_frame(
        &mut self,
        frame: Frame,
        arena: &mut Option<Arena<A>>,
    ) -> Result<Option<StreamEvent<A>>, ParseError> {
        let current = arena.as_mut().ok_or(ParseError::UnexpectedEvent)?;
        let completed = frame.finish(current, &mut self.text)?;
        if let Some(parent) = self.frames.last_mut() {
            let Completed::Element(element) = completed else {
                return Err(ParseError::UnexpectedEvent);
            };
            parent.child(element, current)?;
            Ok(None)
        } else {
            let arena = arena.take().ok_or(ParseError::UnexpectedEvent)?;
            self.reader
                .get_mut()
                .reset(self.config.max_stanza_bytes.get());
            Ok(Some(completed_event(
                completed,
                arena,
                self.root_explicit_attributes,
            )))
        }
    }
}

fn count_node(nodes: &mut usize) -> Result<(), ParseError> {
    if *nodes == MAX_ELEMENT_NODES {
        return Err(BuildError::TreeLimitExceeded.into());
    }
    *nodes += 1;
    Ok(())
}

fn completed_event<A: ChunkAllocator>(
    completed: Completed,
    arena: Arena<A>,
    explicit_attributes: bool,
) -> StreamEvent<A> {
    match completed {
        Completed::Element(value) => StreamEvent::Element(Parsed {
            value,
            arena,
            explicit_attributes,
        }),
        Completed::RejectedStanza(value) => StreamEvent::RejectedStanza(Parsed {
            value,
            arena,
            explicit_attributes,
        }),
        Completed::Stanza(value) => StreamEvent::Stanza(Parsed {
            value,
            arena,
            explicit_attributes,
        }),
    }
}

fn has_explicit_attributes(start: &BytesStart<'_>) -> Result<bool, ParseError> {
    for attribute in start.attributes() {
        if attribute
            .map_err(quick_xml::Error::from)?
            .key
            .as_namespace_binding()
            .is_none()
        {
            return Ok(true);
        }
    }
    Ok(false)
}

async fn validate_stream_start<R: AsyncBufRead + Unpin>(
    input: &mut LimitedReader<R>,
) -> Result<(), ParseError> {
    // quick-xml removes a leading UTF-8 BOM unless the opening bytes are checked first.
    match input
        .fill_buf()
        .await
        .map_err(quick_xml::Error::from)?
        .first()
    {
        Some(b'<') => return Ok(()),
        None => return Err(ParseError::UnexpectedEof),
        _ => {}
    }
    let mut scalar = [0; 4];
    for index in 0..scalar.len() {
        if input
            .read(&mut scalar[index..=index])
            .await
            .map_err(quick_xml::Error::from)?
            == 0
        {
            return Err(ParseError::UnsupportedEncoding);
        }
        match std::str::from_utf8(&scalar[..=index]) {
            Ok(_) => return Err(ParseError::NotWellFormed),
            Err(error) if error.error_len().is_some() => {
                return Err(ParseError::UnsupportedEncoding);
            }
            Err(_) => {}
        }
    }
    Err(ParseError::UnsupportedEncoding)
}

fn validate_declaration(declaration: &BytesDecl<'_>) -> Result<(), ParseError> {
    let start = BytesStart::from_content(declaration.as_ref(), 3);
    names::validate_attribute_spacing(&start)?;
    let mut previous = 0;
    let mut unsupported_encoding = false;
    for attribute in start.attributes() {
        let attribute = attribute.map_err(quick_xml::Error::from)?;
        let order = match attribute.key.as_ref() {
            "version" => 1,
            "encoding" => 2,
            "standalone" => 3,
            _ => return Err(ParseError::NotWellFormed),
        };
        if order <= previous || (previous == 0 && order != 1) {
            return Err(ParseError::NotWellFormed);
        }
        match order {
            1 => {
                if !attribute.value.strip_prefix("1.").is_some_and(|minor| {
                    !minor.is_empty() && minor.bytes().all(|byte| byte.is_ascii_digit())
                }) {
                    return Err(ParseError::NotWellFormed);
                }
            }
            2 => {
                let mut bytes = attribute.value.bytes();
                if !bytes.next().is_some_and(|byte| byte.is_ascii_alphabetic())
                    || !bytes.all(|byte| {
                        byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-')
                    })
                {
                    return Err(ParseError::NotWellFormed);
                }
                unsupported_encoding = !attribute.value.eq_ignore_ascii_case("UTF-8");
            }
            _ if !matches!(attribute.value.as_ref(), "yes" | "no") => {
                return Err(ParseError::NotWellFormed);
            }
            _ => {}
        }
        previous = order;
    }
    if previous == 0 {
        return Err(ParseError::NotWellFormed);
    }
    if unsupported_encoding {
        return Err(ParseError::UnsupportedEncoding);
    }
    Ok(())
}

impl From<quick_xml::Error> for ParseError {
    fn from(error: quick_xml::Error) -> Self {
        if matches!(error, quick_xml::Error::Encoding(_)) {
            return Self::UnsupportedEncoding;
        }
        if matches!(
            &error,
            quick_xml::Error::Escape(quick_xml::escape::EscapeError::UnrecognizedEntity(_, name))
                if xml::validate_name(name, "", false).is_ok()
        ) {
            return Self::RestrictedXml;
        }
        if matches!(
            &error,
            quick_xml::Error::Namespace(
                quick_xml::name::NamespaceError::UnknownPrefix(_)
                    | quick_xml::name::NamespaceError::InvalidXmlPrefixBind(_)
                    | quick_xml::name::NamespaceError::InvalidXmlnsPrefixBind(_)
                    | quick_xml::name::NamespaceError::InvalidPrefixForXml(_)
                    | quick_xml::name::NamespaceError::InvalidPrefixForXmlns(_)
            )
        ) {
            return Self::NotWellFormed;
        }
        if matches!(
            error,
            quick_xml::Error::Syntax(_)
                | quick_xml::Error::IllFormed(_)
                | quick_xml::Error::InvalidAttr(_)
                | quick_xml::Error::Escape(_)
        ) {
            return Self::NotWellFormed;
        }
        if let quick_xml::Error::Io(error) = &error
            && let Some(limit) = error
                .get_ref()
                .and_then(|error| error.downcast_ref::<InputLimit>())
        {
            return Self::SizeLimitExceeded { limit: limit.0 };
        }
        Self::Xml(error)
    }
}

impl From<BuildError> for ParseError {
    fn from(error: BuildError) -> Self {
        Self::Build(error)
    }
}

impl fmt::Display for ParseError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Xml(_) | Self::InvalidXml => "invalid XML input",
            Self::NotWellFormed => "XML input is not well-formed",
            Self::Build(_) => "cannot build incoming XML element",
            Self::SizeLimitExceeded { .. } => "XML input exceeds the byte limit",
            Self::TooManyAttributes => "too many XML attributes",
            Self::InvalidNamespace => "invalid XML namespace",
            Self::BadNamespacePrefix => "content namespace element uses a prefix",
            Self::UnboundNamespacePrefix => "unbound XML namespace prefix",
            Self::UnsupportedEncoding => "XMPP requires UTF-8 input",
            Self::RestrictedXml => "restricted XML construct",
            Self::UnexpectedEvent => "unexpected XML stream event",
            Self::UnexpectedEof => "XML stream ended without a closing tag",
            Self::ParserFailed => "parser failed or its read was cancelled",
        })
    }
}

impl std::error::Error for ParseError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Xml(error) => Some(error),
            Self::Build(error) => Some(error),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests;
