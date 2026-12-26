// SPDX-License-Identifier: Apache-2.0

use quick_xml::events::{BytesStart, Event};
use quick_xml::name::NamespaceResolver;
use quick_xml::reader::Reader;

use super::{ParseError, STORED_NAMESPACE_BINDINGS, names, namespace_resolver};

/// A stored document cut into its root and some of the root's children, each as it is written.
///
/// Reading one takes no memory for what the children hold, and checks only that the tags in there match.
pub struct Outline<'a, const N: usize> {
    /// The local name of the root.
    pub name: &'a str,
    pub namespace: Box<str>,
    /// The namespace prefix of the root with its colon, or an empty string.
    pub prefix: &'a str,
    /// The namespace declarations of the root, each after a space.
    pub declarations: String,
    /// The `xml:lang` and `xml:space` of the root, each after a space. A start tag has a limit of attributes, so any
    /// others would leave no room for what a caller adds.
    pub directives: String,
    pub start_tag: &'a str,
    /// Empty when the start tag closes the root.
    pub end_tag: &'a str,
    /// The first child with each wanted name.
    pub children: [Option<Child<'a>>; N],
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Child<'a> {
    pub xml: &'a str,
    pub has_elements: bool,
}

impl<'a, const N: usize> Outline<'a, N> {
    /// Finds the children that have a name of `wanted` in `namespace`.
    ///
    /// # Errors
    ///
    /// Returns [`ParseError::UnexpectedEvent`] for anything around the root, and otherwise the errors of a parser.
    pub fn read(xml: &'a str, namespace: &str, wanted: [&str; N]) -> Result<Self, ParseError> {
        let mut reader = Reader::from_str(xml);
        let mut namespaces = namespace_resolver(STORED_NAMESPACE_BINDINGS);
        let (root, is_closed) = match reader.read_event()? {
            Event::Start(root) => (root, false),
            Event::Empty(root) => (root, true),
            Event::Eof => return Err(ParseError::UnexpectedEof),
            _ => return Err(ParseError::UnexpectedEvent),
        };
        names::push(&mut namespaces, &root)?;
        let start_tag = &xml[..position(&reader)];
        let name = &start_tag[1..=root.name().into_inner().len()];
        let (prefix, name) = name.split_at(name.find(':').map_or(0, |colon| colon + 1));
        let mut outline = Self {
            name,
            namespace: names::element(&namespaces, &root)?.1.into(),
            prefix,
            declarations: String::new(),
            directives: String::new(),
            start_tag,
            end_tag: "",
            children: [None; N],
        };
        outline.keep_context(&root)?;
        while !is_closed && outline.end_tag.is_empty() {
            let start = position(&reader);
            let event = reader.read_event()?;
            let (Event::Start(child) | Event::Empty(child)) = &event else {
                if matches!(event, Event::End(_)) {
                    outline.end_tag = &xml[start..position(&reader)];
                } else {
                    check_content(&event)?;
                }
                continue;
            };
            let place = outline.place_of(child, namespace, wanted, &mut namespaces)?;
            let has_elements = matches!(event, Event::Start(_)) && skip(&mut reader)?;
            if let Some(place) = place {
                let xml = &xml[start..position(&reader)];
                outline.children[place] = Some(Child { xml, has_elements });
            }
        }
        if position(&reader) != xml.len() {
            return Err(ParseError::UnexpectedEvent);
        }
        Ok(outline)
    }

    fn keep_context(&mut self, root: &BytesStart<'_>) -> Result<(), ParseError> {
        for attribute in root.attributes() {
            let attribute = attribute.map_err(quick_xml::Error::from)?;
            let name = attribute.key.into_inner();
            let kept = if attribute.key.as_namespace_binding().is_some() {
                &mut self.declarations
            } else if matches!(name, "xml:lang" | "xml:space") {
                &mut self.directives
            } else {
                continue;
            };
            let quote = ["\"", "'"][usize::from(attribute.value.contains('"'))];
            kept.extend([" ", name, "=", quote, &attribute.value, quote]);
        }
        Ok(())
    }

    /// Where a child of the root belongs among `children`, unless an earlier one is there.
    fn place_of(
        &self,
        child: &BytesStart<'_>,
        namespace: &str,
        wanted: [&str; N],
        namespaces: &mut NamespaceResolver,
    ) -> Result<Option<usize>, ParseError> {
        let name = child.local_name().into_inner();
        let place = wanted.iter().position(|wanted| *wanted == name);
        let Some(place) = place.filter(|place| self.children[*place].is_none()) else {
            return Ok(None);
        };
        names::push(namespaces, child)?;
        let is_wanted = names::element(namespaces, child)?.1 == namespace;
        namespaces.pop();
        Ok(is_wanted.then_some(place))
    }
}

/// Reads past the end tag of the current element, and returns whether it held elements.
fn skip(reader: &mut Reader<&[u8]>) -> Result<bool, ParseError> {
    let (mut depth, mut has_elements) = (1, false);
    while depth > 0 {
        match reader.read_event()? {
            Event::Start(_) => {
                depth += 1;
                has_elements = true;
            }
            Event::Empty(_) => has_elements = true,
            Event::End(_) => depth -= 1,
            event => check_content(&event)?,
        }
    }
    Ok(has_elements)
}

fn check_content(event: &Event<'_>) -> Result<(), ParseError> {
    match event {
        Event::Text(_) | Event::CData(_) | Event::GeneralRef(_) => Ok(()),
        Event::Eof => Err(ParseError::UnexpectedEof),
        _ => Err(ParseError::RestrictedXml),
    }
}

fn position(reader: &Reader<&[u8]>) -> usize {
    usize::try_from(reader.buffer_position()).unwrap_or(usize::MAX)
}
