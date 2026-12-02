// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::fmt::Write as _;
use std::num::NonZeroUsize;

use lonewolf_util::arena::{Arena, ArenaConfig, ArenaRead, GlobalChunkAllocator};

use super::oracle;
use crate::parser::{ParserConfig, StreamEvent, XmppParser};
use crate::stanza::{ElementRef, NodeRef, Stanza, StanzaErrorCondition, StanzaNamespace};
use crate::test_support::Random;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

struct Profile {
    prefixes: Vec<String>,
    uris: Vec<String>,
    root_declarations: usize,
}

impl Profile {
    fn narrow() -> Self {
        Self {
            prefixes: [
                "a", "b", "c", "ns0", "ns1", "ns2", "ns3", "ns10", "ns01", "p", "q",
            ]
            .map(str::to_owned)
            .to_vec(),
            uris: [
                "urn:u0",
                "urn:u1",
                "urn:u2",
                "urn:u3",
                "jabber:client",
                "jabber:server",
                "jabber:component:accept",
                "http://etherx.jabber.org/streams",
            ]
            .map(str::to_owned)
            .to_vec(),
            root_declarations: 6,
        }
    }

    fn wide() -> Self {
        let mut prefixes: Vec<String> = (0..24).map(|index| format!("ns{index}")).collect();
        prefixes.extend((0..16).map(|index| format!("w{index}")));
        let mut uris: Vec<String> = (0..10).map(|index| format!("urn:wide:{index}")).collect();
        uris.extend((0..3).map(|index| format!("urn:long:{index}:{}", "u".repeat(100))));
        uris.extend(
            ["jabber:client", "jabber:server", "jabber:component:accept"].map(str::to_owned),
        );
        Self {
            prefixes,
            uris,
            root_declarations: 36,
        }
    }
}
const NAMES: [&str; 4] = ["x", "y", "z", "item"];
const ATTRIBUTES: [&str; 4] = ["k", "l", "m", "n"];
const STANZA_NAMESPACES: [StanzaNamespace; 3] = [
    StanzaNamespace::Client,
    StanzaNamespace::Server,
    StanzaNamespace::ComponentAccept,
];

struct Scope(Vec<(String, String)>);

impl Scope {
    fn resolve(&self, prefix: &str) -> Option<&str> {
        self.0
            .iter()
            .rev()
            .find(|(bound, _)| bound == prefix)
            .map(|(_, uri)| uri.as_str())
    }

    fn named(&self) -> Vec<&str> {
        let mut names: Vec<&str> = self
            .0
            .iter()
            .map(|(prefix, _)| prefix.as_str())
            .filter(|prefix| !prefix.is_empty())
            .collect();
        names.sort_unstable();
        names.dedup();
        names
    }
}

fn declarations(random: &mut Random, profile: &Profile, scope: &mut Scope, limit: usize) -> String {
    let mut text = String::new();
    let mut declared = HashSet::new();
    for _ in 0..random.below(limit + 1) {
        let prefix = if random.below(4) == 0 {
            ""
        } else {
            random.pick(&profile.prefixes)
        };
        if !declared.insert(prefix) {
            continue;
        }
        let uri = if prefix.is_empty() && random.below(6) == 0 {
            ""
        } else {
            random.pick(&profile.uris)
        };
        if prefix.is_empty() {
            write!(text, " xmlns='{uri}'").ok();
        } else {
            write!(text, " xmlns:{prefix}='{uri}'").ok();
        }
        scope.0.push((prefix.to_owned(), uri.to_owned()));
    }
    text
}

fn attributes(random: &mut Random, scope: &Scope) -> String {
    let mut text = String::new();
    let mut used = HashSet::new();
    let named = scope.named();
    for _ in 0..random.below(5) {
        let name = random.pick(&ATTRIBUTES);
        let prefix = if named.is_empty() || random.below(2) == 0 {
            ""
        } else {
            named[random.below(named.len())]
        };
        let key = (
            name,
            prefix
                .is_empty()
                .then_some("")
                .or_else(|| scope.resolve(prefix)),
        );
        if !used.insert(key) {
            continue;
        }
        if prefix.is_empty() {
            write!(text, " {name}='v'").ok();
        } else {
            write!(text, " {prefix}:{name}='v'").ok();
        }
    }
    if random.below(8) == 0 {
        text.push_str(" xml:lang='en'");
    }
    text
}

fn element(
    random: &mut Random,
    profile: &Profile,
    scope: &mut Scope,
    depth: usize,
    root: bool,
) -> String {
    let mark = scope.0.len();
    let mut tag = String::new();
    let name = if root { "message" } else { random.pick(&NAMES) };
    let declared = declarations(
        random,
        profile,
        scope,
        if root { profile.root_declarations } else { 3 },
    );
    let named = scope.named();
    if !root && !named.is_empty() && random.below(3) == 0 {
        let prefix = named[random.below(named.len())];
        if scope.resolve(prefix) != Some("") {
            tag.push_str(prefix);
            tag.push(':');
        }
    }
    tag.push_str(name);
    let attributes = attributes(random, scope);
    let mut body = String::new();
    if depth > 0 {
        for _ in 0..random.below(4) {
            if random.below(5) == 0 {
                body.push_str("text");
            } else {
                body.push_str(&element(random, profile, scope, depth - 1, false));
            }
        }
    }
    scope.0.truncate(mark);
    let root_attributes = if root {
        " from='a@remote.example/r' to='b@local.example' type='chat'"
    } else {
        ""
    };
    if body.is_empty() {
        format!("<{tag}{root_attributes}{declared}{attributes}/>")
    } else {
        format!("<{tag}{root_attributes}{declared}{attributes}>{body}</{tag}>")
    }
}

fn parse(content: StanzaNamespace, header: &str, xml: &str) -> Option<(Stanza, Arena)> {
    futures_executor::block_on(async {
        let input = format!(
            "<stream:stream xmlns:stream='http://etherx.jabber.org/streams' xmlns='{}'{header}>{xml}",
            content.as_str()
        );
        let mut parser = XmppParser::new(
            input.as_bytes(),
            ParserConfig {
                max_stanza_bytes: NonZeroUsize::new(input.len())?,
                arena: ArenaConfig::default(),
            },
            GlobalChunkAllocator,
        );
        parser.next_event().await.ok()??;
        match parser.next_event().await {
            Ok(Some(StreamEvent::Stanza(parsed))) => Some(parsed.into_parts()),
            _ => None,
        }
    })
}

fn elements<'a, R: ArenaRead>(
    element: &ElementRef<'a, R>,
    visit: &mut impl FnMut(&ElementRef<'a, R>) -> TestResult,
) -> TestResult {
    visit(element)?;
    for node in element.children()? {
        if let NodeRef::Element(child) = node? {
            elements(&child, visit)?;
        }
    }
    Ok(())
}

fn compare_stanza(
    stanza: &Stanza,
    arena: &Arena,
    namespace: StanzaNamespace,
    source: &str,
) -> TestResult {
    let view = stanza.resolve(arena)?;
    let expected = oracle::stanza_xml(&view, namespace)?;
    let mut actual = String::new();
    view.write_xml_as(namespace, &mut actual)?;
    assert_eq!(actual, expected, "{source}");
    let mut asynchronous = Vec::new();
    futures_executor::block_on(view.write_xml_async_as(namespace, &mut asynchronous))?;
    assert_eq!(String::from_utf8(asynchronous)?, expected, "{source}");
    Ok(())
}

fn compare_elements(stanza: &Stanza, arena: &Arena, source: &str) -> TestResult {
    for child in stanza.resolve(arena)?.children()? {
        elements(&child?, &mut |element| {
            let expected = oracle::element_xml(element)?;
            let mut actual = String::new();
            element.write_xml(&mut actual)?;
            assert_eq!(actual, expected, "{source}");
            let mut asynchronous = Vec::new();
            futures_executor::block_on(element.write_xml_async(&mut asynchronous))?;
            assert_eq!(String::from_utf8(asynchronous)?, expected, "{source}");
            Ok(())
        })?;
    }
    Ok(())
}

fn written(stanza: &Stanza, arena: &Arena, namespace: StanzaNamespace) -> TestResult<String> {
    let mut xml = String::new();
    stanza.resolve(arena)?.write_xml_as(namespace, &mut xml)?;
    Ok(xml)
}

fn compare_copies(stanza: &Stanza, arena: &mut Arena, source: &str) -> TestResult {
    let mut compacted = Arena::try_new(ArenaConfig::default())?;
    let compact = stanza.resolve(arena)?.compact_in(&mut compacted)?;
    let condition = StanzaErrorCondition::ServiceUnavailable;
    let mut copied = Arena::try_new(ArenaConfig::default())?;
    let copied_reply = stanza
        .resolve(arena)?
        .error_reply_copied_in(&mut copied, condition, None, condition.default_text())?
        .build()?;
    let in_place_reply = stanza
        .error_reply_described_in(arena, condition, None, condition.default_text())?
        .build()?;
    for namespace in STANZA_NAMESPACES {
        let expected = written(stanza, arena, namespace)?;
        assert_eq!(
            written(&compact, &compacted, namespace)?,
            expected,
            "{source}"
        );
        assert_eq!(
            written(&copied_reply, &copied, namespace)?,
            written(&in_place_reply, arena, namespace)?,
            "{source}"
        );
    }
    Ok(())
}

fn compare_random_trees(profile: &Profile, seed: u64, rounds: usize, minimum: usize) -> TestResult {
    let mut random = Random(seed);
    let mut parsed = 0;
    let mut rescoped = 0;
    for round in 0..rounds {
        let content = STANZA_NAMESPACES[round % 3];
        let mut scope = Scope(vec![(String::new(), content.as_str().to_owned())]);
        let header = if random.below(4) == 0 {
            scope.0.push(("hb".to_owned(), "urn:header".to_owned()));
            " xmlns:hb='urn:header'"
        } else {
            ""
        };
        let depth = 1 + random.below(4);
        let xml = element(&mut random, profile, &mut scope, depth, true);
        let Some((stanza, mut arena)) = parse(content, header, &xml) else {
            continue;
        };
        parsed += 1;
        compare_elements(&stanza, &arena, &xml)?;
        compare_copies(&stanza, &mut arena, &xml)?;
        for namespace in STANZA_NAMESPACES {
            compare_stanza(&stanza, &arena, namespace, &xml)?;
            if let Ok(derived) = stanza.rescope_derive_in(namespace, &mut arena) {
                rescoped += 1;
                compare_stanza(&derived, &arena, namespace, &xml)?;
                compare_elements(&derived, &arena, &xml)?;
                compare_copies(&derived, &mut arena, &xml)?;
            }
        }
    }
    assert!(parsed > minimum, "{parsed}");
    assert!(rescoped > minimum, "{rescoped}");
    Ok(())
}

#[test]
fn scoped_writer_matches_the_reference_algorithm_on_random_trees() -> TestResult {
    compare_random_trees(&Profile::narrow(), 0x9e37_79b9_7f4a_7c15, 900, 300)
}

#[test]
fn scoped_writer_matches_the_reference_algorithm_on_trees_with_many_bindings() -> TestResult {
    compare_random_trees(&Profile::wide(), 0x2545_f491_4f6c_dd1d, 500, 60)
}
