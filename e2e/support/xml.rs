// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::error::Error;
use std::fmt;
use std::io::{BufReader, Cursor, Read, Write};

use quick_xml::events::{BytesStart, Event};
use quick_xml::name::ResolveResult;
use quick_xml::reader::NsReader;

use super::TestResult;

const DEFAULT_MAX_RESPONSE_BYTES: u64 = 1024 * 1024;

#[derive(Debug)]
struct OperationError {
    operation: &'static str,
    source: Box<dyn Error>,
}

impl fmt::Display for OperationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}: {}", self.operation, self.source)
    }
}

impl Error for OperationError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(self.source.as_ref())
    }
}

pub fn context(operation: &'static str, source: Box<dyn Error>) -> Box<dyn Error> {
    Box::new(OperationError { operation, source })
}

pub trait CloseTransport: Read + Write {
    fn close_notify(&mut self) -> std::io::Result<()>;
}

impl CloseTransport for std::net::TcpStream {
    fn close_notify(&mut self) -> std::io::Result<()> {
        self.shutdown(std::net::Shutdown::Write)
    }
}

impl CloseTransport for rustls::StreamOwned<rustls::ClientConnection, std::net::TcpStream> {
    fn close_notify(&mut self) -> std::io::Result<()> {
        self.conn.send_close_notify();
        self.flush()
    }
}

pub const STREAM_NAMESPACE: &str = "http://etherx.jabber.org/streams";

#[derive(Debug, PartialEq, Eq)]
pub struct Element {
    pub name: String,
    pub namespace: String,
    attributes: BTreeMap<String, String>,
    namespace_bindings: BTreeMap<String, String>,
    pub children: Vec<Element>,
    pub text: String,
}

impl Element {
    fn from_start<R>(reader: &NsReader<R>, start: &BytesStart<'_>) -> TestResult<Self> {
        let (namespace, name) = reader.resolver().resolve_element(start.name());
        let namespace = match namespace {
            ResolveResult::Bound(namespace) => namespace.as_ref().into(),
            ResolveResult::Unbound => String::new(),
            ResolveResult::Unknown(_) => return Err("unbound XML namespace prefix".into()),
        };
        let mut attributes = BTreeMap::new();
        for attribute in start.attributes() {
            let attribute = attribute?;
            attributes.insert(
                attribute.key.as_ref().into(),
                attribute
                    .normalized_value(quick_xml::XmlVersion::Implicit1_0)?
                    .into_owned(),
            );
        }
        let namespace_bindings = reader
            .resolver()
            .bindings()
            .map(|(prefix, namespace)| {
                let prefix = match prefix {
                    quick_xml::name::PrefixDeclaration::Default => "",
                    quick_xml::name::PrefixDeclaration::Named(prefix) => prefix,
                };
                (prefix.into(), namespace.into_inner().into())
            })
            .collect();
        Ok(Self {
            namespace_bindings,
            name: name.as_ref().into(),
            namespace,
            attributes,
            children: Vec::new(),
            text: String::new(),
        })
    }

    pub fn assert_xml(&self, expected: &str) -> TestResult {
        self.assert_xml_with_max_bytes(expected, DEFAULT_MAX_RESPONSE_BYTES)
    }

    fn assert_xml_with_max_bytes(&self, expected: &str, max_bytes: u64) -> TestResult {
        let mut stream = XmlStream::new(Cursor::new(expected.as_bytes()));
        let expected = stream.receive_with_max_bytes(max_bytes)?;
        self.assert_same_content(&expected);
        Ok(())
    }

    fn assert_same_content(&self, expected: &Self) {
        self.assert_name(&expected.namespace, &expected.name);
        assert!(
            self.content_attributes().eq(expected.content_attributes()),
            "attributes differ: actual {self:?}, expected {expected:?}"
        );
        if self.children.is_empty()
            || !self.text.trim().is_empty()
            || !expected.text.trim().is_empty()
        {
            assert_eq!(self.text, expected.text, "{self:?}");
        }
        assert_eq!(self.children.len(), expected.children.len(), "{self:?}");
        for (actual, expected) in self.children.iter().zip(&expected.children) {
            actual.assert_same_content(expected);
        }
    }

    fn content_attributes(&self) -> impl Iterator<Item = (&String, &String)> {
        self.attributes
            .iter()
            .filter(|(name, _)| *name != "xmlns" && !name.starts_with("xmlns:"))
    }

    pub fn assert_name(&self, namespace: &str, name: &str) {
        assert_eq!(self.namespace, namespace, "{self:?}");
        assert_eq!(self.name, name, "{self:?}");
    }

    pub fn attribute(&self, name: &str) -> Option<&str> {
        self.attributes.get(name).map(String::as_str)
    }

    /// Whether this element or one of its descendants declares a prefix for `namespace`.
    pub fn declares_namespace(&self, namespace: &str) -> bool {
        self.attributes.iter().any(|(name, value)| {
            (name == "xmlns" || name.starts_with("xmlns:")) && value == namespace
        }) || self
            .children
            .iter()
            .any(|child| child.declares_namespace(namespace))
    }

    pub fn without_attribute(mut self, name: &str) -> Self {
        self.attributes.remove(name);
        self
    }

    pub fn resolve_qname<'a>(&'a self, value: &'a str) -> TestResult<(&'a str, &'a str)> {
        let (prefix, local) = value.split_once(':').unwrap_or(("", value));
        let namespace = if prefix == "xml" {
            "http://www.w3.org/XML/1998/namespace"
        } else {
            match self.namespace_bindings.get(prefix) {
                Some(namespace) => namespace.as_str(),
                None if prefix.is_empty() => "",
                None => return Err(format!("unbound QName prefix {prefix}").into()),
            }
        };
        Ok((namespace, local))
    }

    pub fn attribute_in(&self, name: &str, namespace: &str) -> TestResult<Option<&str>> {
        for (key, value) in self.content_attributes() {
            let (actual_namespace, actual_name) = if key.contains(':') {
                self.resolve_qname(key)?
            } else {
                ("", key.as_str())
            };
            if actual_namespace == namespace && actual_name == name {
                return Ok(Some(value));
            }
        }
        Ok(None)
    }

    pub fn child(&self, namespace: &str, name: &str) -> TestResult<&Self> {
        self.children
            .iter()
            .find(|child| child.namespace == namespace && child.name == name)
            .ok_or_else(|| format!("missing {{{namespace}}}{name} in {self:?}").into())
    }
}

pub struct XmlStream<R> {
    reader: NsReader<BufReader<R>>,
    buffer: Vec<u8>,
    footer_sent: bool,
}

impl<R: Read> XmlStream<R> {
    pub fn new(transport: R) -> Self {
        Self::from_buffered(BufReader::new(transport))
    }

    fn from_buffered(transport: BufReader<R>) -> Self {
        let mut reader = NsReader::from_reader(transport);
        reader.config_mut().expand_empty_elements = true;
        Self {
            reader,
            buffer: Vec::new(),
            footer_sent: false,
        }
    }

    pub fn into_inner(self) -> BufReader<R> {
        self.reader.into_inner()
    }

    pub fn restart(self) -> Self {
        Self::from_buffered(self.into_inner())
    }

    pub fn transport(&mut self) -> &mut R {
        self.reader.get_mut().get_mut()
    }

    pub fn has_buffered_input(&self) -> bool {
        !self.reader.get_ref().buffer().is_empty()
    }

    pub fn send(&mut self, xml: &str) -> TestResult
    where
        R: Write,
    {
        self.send_bytes(xml.as_bytes())?;
        if xml == "</stream:stream>" {
            self.footer_sent = true;
        }
        Ok(())
    }

    pub fn send_bytes(&mut self, xml: &[u8]) -> TestResult
    where
        R: Write,
    {
        let transport = self.transport();
        transport.write_all(xml)?;
        transport.flush()?;
        Ok(())
    }

    pub fn open(&mut self) -> TestResult<Element>
    where
        R: Write,
    {
        self.open_with(super::OPEN)?;
        self.features()
    }

    pub fn open_with(&mut self, opening: &str) -> TestResult<Element>
    where
        R: Write,
    {
        self.send(opening)?;
        loop {
            self.buffer.clear();
            match self.reader.read_event_into(&mut self.buffer)? {
                Event::Start(start) => {
                    let header = Element::from_start(&self.reader, &start)?;
                    assert_eq!(header.name, "stream");
                    assert_eq!(header.namespace, STREAM_NAMESPACE);
                    return Ok(header);
                }
                Event::Decl(_) => {}
                event => return Err(format!("expected stream opening, received {event:?}").into()),
            }
        }
    }

    pub fn features(&mut self) -> TestResult<Element> {
        let features = self.receive()?;
        assert_eq!(features.name, "features");
        assert_eq!(features.namespace, STREAM_NAMESPACE);
        Ok(features)
    }

    pub fn receive(&mut self) -> TestResult<Element> {
        self.receive_or_footer()?
            .ok_or_else(|| "stream ended before response".into())
    }

    pub fn receive_with_max_bytes(&mut self, max_bytes: u64) -> TestResult<Element> {
        self.receive_or_footer_with_max_bytes(max_bytes)?
            .ok_or_else(|| "stream ended before response".into())
    }

    pub fn receive_or_footer(&mut self) -> TestResult<Option<Element>> {
        self.receive_or_footer_with_max_bytes(DEFAULT_MAX_RESPONSE_BYTES)
    }

    fn receive_or_footer_with_max_bytes(&mut self, max_bytes: u64) -> TestResult<Option<Element>> {
        let start_offset = self.reader.buffer_position();
        let mut stack: Vec<Element> = Vec::new();
        loop {
            if self.reader.buffer_position() - start_offset > max_bytes || stack.len() > 128 {
                return Err("XML response exceeded test limits".into());
            }
            self.buffer.clear();
            match self.reader.read_event_into(&mut self.buffer)? {
                Event::Start(start) => stack.push(Element::from_start(&self.reader, &start)?),
                Event::End(end) => {
                    if stack.is_empty() {
                        let (namespace, name) = self.reader.resolver().resolve_element(end.name());
                        if name.as_ref() == "stream"
                            && matches!(namespace, ResolveResult::Bound(ns) if ns.as_ref() == STREAM_NAMESPACE)
                        {
                            return Ok(None);
                        }
                        return Err("unexpected closing element".into());
                    }
                    let element = stack.pop().ok_or("missing response element")?;
                    match stack.last_mut() {
                        Some(parent) => parent.children.push(element),
                        None => return Ok(Some(element)),
                    }
                }
                Event::Text(text) => {
                    let text = text.xml_content(quick_xml::XmlVersion::Implicit1_0);
                    if let Some(element) = stack.last_mut() {
                        element.text.push_str(&text);
                    } else if !text.trim().is_empty() {
                        return Err("unexpected text between stanzas".into());
                    }
                }
                Event::GeneralRef(reference) => {
                    let text = format!("&{};", reference.as_ref());
                    let text = quick_xml::escape::unescape(&text)?;
                    stack
                        .last_mut()
                        .ok_or("entity outside stanza")?
                        .text
                        .push_str(&text);
                }
                Event::CData(text) => {
                    stack
                        .last_mut()
                        .ok_or("CDATA outside stanza")?
                        .text
                        .push_str(text.as_ref());
                }
                event => return Err(format!("unexpected XML event: {event:?}").into()),
            }
        }
    }

    pub fn expect_xml(&mut self, expected: &str) -> TestResult {
        self.expect_xml_with_max_bytes(expected, DEFAULT_MAX_RESPONSE_BYTES)
    }

    pub fn expect_xml_with_max_bytes(&mut self, expected: &str, max_bytes: u64) -> TestResult {
        self.receive_with_max_bytes(max_bytes)?
            .assert_xml_with_max_bytes(expected, max_bytes)
    }

    pub fn expect_stream_error(&mut self, condition: &str) -> TestResult
    where
        R: CloseTransport,
    {
        self.expect_stream_error_after_stanzas(condition, 0)
    }

    pub fn expect_stream_error_after_stanzas(
        &mut self,
        condition: &str,
        max_stanzas: usize,
    ) -> TestResult
    where
        R: CloseTransport,
    {
        for _ in 0..=max_stanzas {
            let error = self
                .receive()
                .map_err(|error| context("receive stream error", error))?;
            if error.namespace == STREAM_NAMESPACE && error.name == "error" {
                assert_eq!(error.children.len(), 1, "{error:?}");
                error.child(super::STREAM_ERRORS, condition)?;
                self.expect_footer()
                    .map_err(|error| context("receive stream footer", error))?;
                return self
                    .complete_close(true)
                    .map_err(|error| context("complete stream error closure", error));
            }
            assert_eq!(error.namespace, "jabber:client", "{error:?}");
            assert_eq!(error.name, "presence", "{error:?}");
        }
        Err("stream error did not follow bounded notifications".into())
    }

    pub fn close(&mut self) -> TestResult
    where
        R: CloseTransport,
    {
        self.close_with_footer("</stream:stream>")
    }

    pub fn close_with_footer(&mut self, footer: &str) -> TestResult
    where
        R: CloseTransport,
    {
        self.send(footer)?;
        self.footer_sent = true;
        self.expect_end()
    }

    pub fn expect_end(&mut self) -> TestResult
    where
        R: CloseTransport,
    {
        self.expect_footer()?;
        self.complete_close(false)
    }

    fn complete_close(&mut self, allow_disconnected: bool) -> TestResult
    where
        R: CloseTransport,
    {
        let result = (|| -> TestResult {
            if !self.footer_sent {
                self.send("</stream:stream>")?;
            }
            self.transport().close_notify()?;
            Ok(())
        })();
        if let Err(error) = result {
            let disconnected = error.downcast_ref::<std::io::Error>().is_some_and(|error| {
                matches!(
                    error.kind(),
                    std::io::ErrorKind::BrokenPipe | std::io::ErrorKind::ConnectionReset
                )
            });
            if !allow_disconnected || !disconnected {
                return Err(error);
            }
        }
        self.expect_eof()
    }

    pub fn expect_footer(&mut self) -> TestResult {
        self.buffer.clear();
        match self.reader.read_event_into(&mut self.buffer)? {
            Event::End(end) => {
                let (namespace, name) = self.reader.resolver().resolve_element(end.name());
                assert_eq!(name.as_ref(), "stream");
                assert!(
                    matches!(namespace, ResolveResult::Bound(ns) if ns.as_ref() == STREAM_NAMESPACE)
                );
            }
            event => return Err(format!("expected stream footer, received {event:?}").into()),
        }
        Ok(())
    }

    pub fn expect_eof(&mut self) -> TestResult {
        let mut byte = [0];
        match self.reader.get_mut().read_exact(&mut byte) {
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::UnexpectedEof | std::io::ErrorKind::ConnectionReset
                ) =>
            {
                Ok(())
            }
            result => Err(format!("expected transport closure, received {result:?}").into()),
        }
    }
}
