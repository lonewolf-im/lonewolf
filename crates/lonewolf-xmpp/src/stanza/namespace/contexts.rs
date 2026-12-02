// SPDX-License-Identifier: Apache-2.0

use lonewolf_util::arena::{Arena, ArenaConfig};

use super::*;
use crate::stanza::{CLIENT_NAMESPACE, SERVER_NAMESPACE};

const THIRD_STANZA_NAMESPACE: &str = "jabber:test:third";

type TestResult = Result<(), Box<dyn std::error::Error>>;

const PREFIXES: [&str; 10] = ["", "", "a", "b", "c", "ns0", "ns1", "ns2", "ns5", "ns05"];
const URIS: [&str; 8] = [
    "urn:u0",
    "urn:u1",
    "urn:u2",
    CLIENT_NAMESPACE,
    SERVER_NAMESPACE,
    THIRD_STANZA_NAMESPACE,
    "",
    "urn:long:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
];

struct Random(u64);

impl Random {
    fn below(&mut self, limit: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % limit as u64) as usize
    }
}

struct Node {
    context: NamespaceContext,
    rescope: Option<Rescope<'static>>,
    namespace: &'static str,
    children: Vec<Node>,
}

fn bindings(
    context: NamespaceContext,
    arena: &Arena,
) -> Result<Vec<(String, String)>, Box<dyn std::error::Error>> {
    let mut found = Vec::new();
    let mut current = context;
    while let Some(handle) = current.0 {
        let binding = arena.get(handle)?;
        found.push((
            arena.get(binding.prefix)?.to_owned(),
            arena.get(binding.namespace)?.to_owned(),
        ));
        current = binding.parent;
    }
    found.reverse();
    Ok(found)
}

fn extend(
    random: &mut Random,
    mut context: NamespaceContext,
    arena: &mut Arena,
    limit: usize,
) -> Result<NamespaceContext, Box<dyn std::error::Error>> {
    for _ in 0..random.below(limit + 1) {
        let prefix = PREFIXES[random.below(PREFIXES.len())];
        let uri = URIS[random.below(URIS.len())];
        if uri.is_empty() && !prefix.is_empty() {
            continue;
        }
        context.bind(prefix, uri, arena)?;
    }
    Ok(context)
}

fn twin(
    context: NamespaceContext,
    arena: &mut Arena,
) -> Result<NamespaceContext, Box<dyn std::error::Error>> {
    let mut copy = NamespaceContext::default();
    for (prefix, uri) in bindings(context, arena)? {
        copy.bind(&prefix, &uri, arena)?;
    }
    Ok(copy)
}

fn rescope(random: &mut Random) -> Option<Rescope<'static>> {
    match random.below(5) {
        0 => Some(Rescope {
            from: CLIENT_NAMESPACE,
            to: SERVER_NAMESPACE,
        }),
        1 => Some(Rescope {
            from: SERVER_NAMESPACE,
            to: CLIENT_NAMESPACE,
        }),
        2 => Some(Rescope {
            from: SERVER_NAMESPACE,
            to: THIRD_STANZA_NAMESPACE,
        }),
        _ => None,
    }
}

fn grow(
    random: &mut Random,
    parent: NamespaceContext,
    originals: &mut Vec<NamespaceContext>,
    depth: usize,
    arena: &mut Arena,
) -> Result<Node, Box<dyn std::error::Error>> {
    let mut children = Vec::new();
    if depth > 0 {
        let original = twin(parent, arena)?;
        originals.push(original);
        for _ in 0..random.below(5) {
            let context = match random.below(12) {
                0..=3 => extend(random, parent, arena, 3)?,
                4..=6 => extend(random, original, arena, 2)?,
                7 => extend(random, twin(parent, arena)?, arena, 2)?,
                8 => NamespaceContext::default(),
                9 | 10 => {
                    let ancestor = originals[random.below(originals.len())];
                    extend(random, ancestor, arena, 2)?
                }
                _ => extend(random, NamespaceContext::default(), arena, 4)?,
            };
            children.push(grow(random, context, originals, depth - 1, arena)?);
        }
        originals.pop();
    }
    Ok(Node {
        context: parent,
        rescope: rescope(random),
        namespace: URIS[random.below(URIS.len())],
        children,
    })
}

fn describe(prefix: Prefix<'_>) -> String {
    let mut text = String::new();
    prefix.write(&mut text).ok();
    text
}

fn compare<'a>(
    node: &Node,
    parent: Option<ContextView<'a>>,
    scope: &mut Scope<'a>,
    arena: &'a Arena,
    random: &mut Random,
    visited: &mut usize,
) -> TestResult {
    let view = ContextView {
        context: node.context,
        rescope: node.rescope,
    };
    let effective = node.rescope.map_or(node.namespace, |rescope| rescope.to);
    let parent_namespace = [None, Some(CLIENT_NAMESPACE), Some("urn:u1")][random.below(3)];
    let expected_prefix = view.element_prefix(effective, arena)?;
    let mark = scope.open(view, arena)?;
    let prefix = scope.element_prefix(effective);
    assert_eq!(describe(prefix), describe(expected_prefix));
    let mut expected = String::new();
    view.write(
        arena,
        &mut expected,
        expected_prefix,
        effective,
        parent_namespace,
        parent,
    )?;
    let mut actual = String::new();
    scope.write(&mut actual, prefix, effective, parent_namespace)?;
    assert_eq!(actual, expected);
    let mut asynchronous = Vec::new();
    futures_executor::block_on(scope.write_async(
        &mut asynchronous,
        prefix,
        effective,
        parent_namespace,
    ))?;
    assert_eq!(asynchronous, expected.as_bytes());
    assert_eq!(
        scope.child_default(prefix, effective, parent_namespace),
        view.child_default(expected_prefix, effective, parent_namespace, arena)?
    );
    let (mut left, mut right) = (random.below(4), 0);
    right += left;
    for namespace in URIS.iter().chain(&["urn:unbound", "urn:other"]) {
        let old = view.attribute_prefix(namespace, &mut left, arena)?;
        let new = scope.attribute_prefix(namespace, &mut right);
        assert_eq!(describe(new), describe(old), "{namespace}");
        assert_eq!(right, left);
    }
    *visited += 1;
    for child in &node.children {
        compare(child, Some(view), scope, arena, random, visited)?;
    }
    scope.close(mark);
    Ok(())
}

#[test]
fn scoped_declarations_match_the_reference_for_random_context_trees() -> TestResult {
    let mut random = Random(0x1234_5678_9abc_def1);
    let mut visited = 0;
    for _ in 0..300 {
        let mut arena = Arena::try_new(ArenaConfig::default())?;
        let root = extend(&mut random, NamespaceContext::default(), &mut arena, 12)?;
        let tree = grow(&mut random, root, &mut Vec::new(), 4, &mut arena)?;
        let mut scope = Scope::default();
        compare(&tree, None, &mut scope, &arena, &mut random, &mut visited)?;
    }
    assert!(visited > 2000, "{visited}");
    Ok(())
}

#[test]
fn generated_prefixes_match_the_reference_across_occupancy_word_boundaries() -> TestResult {
    let namespaces: Vec<String> = (0..300)
        .map(|index| format!("urn:unbound:{index}"))
        .collect();
    for occupied in [
        (0..64).collect::<Vec<_>>(),
        (0..65).collect(),
        (0..128).collect(),
        (0..300).collect(),
        (60..70).chain(126..131).chain(250..260).collect(),
        (0..520).step_by(3).collect(),
    ] {
        let mut arena = Arena::try_new(ArenaConfig::default())?;
        let mut context = NamespaceContext::default();
        context.bind("", CLIENT_NAMESPACE, &mut arena)?;
        for number in &occupied {
            context.bind(&format!("ns{number}"), "urn:occupied", &mut arena)?;
        }
        let view = ContextView {
            context,
            rescope: None,
        };
        let mut scope = Scope::default();
        scope.open(view, &arena)?;
        assert_eq!(
            describe(scope.element_prefix("urn:unbound")),
            describe(view.element_prefix("urn:unbound", &arena)?)
        );
        let (mut old, mut new) = (0, 0);
        for namespace in &namespaces {
            let expected = view.attribute_prefix(namespace, &mut old, &arena)?;
            let actual = scope.attribute_prefix(namespace, &mut new);
            assert_eq!(describe(actual), describe(expected), "{occupied:?}");
            assert_eq!(new, old);
        }
    }
    Ok(())
}
