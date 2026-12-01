// SPDX-License-Identifier: Apache-2.0

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::fmt;

use lonewolf_util::arena::{Arena, ArenaConfig};

use super::scope::{COMPARED_BYTES, OPERATIONS};
use super::*;
use crate::jid::Jid;
use crate::stanza::element::ElementFrame;
use crate::stanza::{
    CLIENT_NAMESPACE, Element, MessageType, SERVER_NAMESPACE, Stanza, StanzaNamespace, StanzaType,
};

struct CountingAllocator;

thread_local! {
    static ALLOCATIONS: Cell<usize> = const { Cell::new(0) };
}

unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATIONS.with(|total| total.set(total.get() + 1));
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        unsafe { System.dealloc(pointer, layout) }
    }

    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        ALLOCATIONS.with(|total| total.set(total.get() + 1));
        unsafe { System.realloc(pointer, layout, size) }
    }
}

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const LIMITS: [usize; 2] = [64, 128];
const SMALL: usize = 500;
const LARGE: usize = 1000;

struct Shape {
    stanza: Stanza,
    arena: Arena,
    target: StanzaNamespace,
}

struct Counter(usize);

impl fmt::Write for Counter {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        self.0 += text.len();
        Ok(())
    }
}

#[derive(Debug)]
struct Work {
    operations: usize,
    compared: usize,
    output: usize,
    allocations: usize,
}

fn chain(
    arena: &mut Arena,
    default: &str,
    base: &str,
    bindings: usize,
) -> TestResult<NamespaceContext> {
    let mut context = NamespaceContext::default();
    context.bind("", default, arena)?;
    for index in 0..bindings - 1 {
        context.bind(
            &format!("{base}{index}"),
            &format!("urn:test:{index}"),
            arena,
        )?;
    }
    Ok(context)
}

fn element(
    arena: &mut Arena,
    name: &str,
    namespace: &str,
    context: NamespaceContext,
    attributes: &[(String, String)],
    children: Vec<Element>,
) -> TestResult<Element> {
    let mut frame = ElementFrame::new(name, namespace, arena)?;
    frame.set_namespaces(context);
    for (name, namespace) in attributes {
        frame.attribute(name, namespace, "1", arena)?;
    }
    for child in children {
        frame.child(child, arena)?;
    }
    Ok(frame.finish(arena)?)
}

fn stanza(
    mut arena: Arena,
    namespace: StanzaNamespace,
    context: NamespaceContext,
    children: Vec<Element>,
    target: StanzaNamespace,
) -> TestResult<Shape> {
    let from = Jid::parse_in("a@remote.example/r", &mut arena)?;
    let to = Jid::parse_in("b@local.example", &mut arena)?;
    let mut builder = Stanza::builder_in(
        StanzaType::Message(MessageType::Chat),
        namespace,
        &mut arena,
    )
    .from(Some(from))?
    .to(Some(to))?;
    builder.namespaces = context;
    for child in children {
        builder = builder.child(child)?;
    }
    let stanza = builder.build()?;
    Ok(Shape {
        stanza,
        arena,
        target,
    })
}

fn prefixed_attributes(bindings: usize, elements: usize) -> TestResult<Shape> {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let context = chain(&mut arena, CLIENT_NAMESPACE, "p", bindings)?;
    let attributes: Vec<(String, String)> = (0..10)
        .map(|index| ("a".to_owned(), format!("urn:test:{index}")))
        .collect();
    let mut children = Vec::new();
    for _ in 0..elements {
        children.push(element(
            &mut arena,
            "e",
            CLIENT_NAMESPACE,
            context,
            &attributes,
            Vec::new(),
        )?);
    }
    stanza(
        arena,
        StanzaNamespace::Client,
        context,
        children,
        StanzaNamespace::Client,
    )
}

fn binding_per_leaf(bindings: usize, elements: usize) -> TestResult<Shape> {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let context = chain(&mut arena, CLIENT_NAMESPACE, "p", bindings)?;
    let mut children = Vec::new();
    for _ in 0..elements {
        let mut leaf = context;
        leaf.bind("q", "urn:q", &mut arena)?;
        children.push(element(
            &mut arena,
            "l",
            CLIENT_NAMESPACE,
            leaf,
            &[],
            Vec::new(),
        )?);
    }
    stanza(
        arena,
        StanzaNamespace::Client,
        context,
        children,
        StanzaNamespace::Client,
    )
}

fn generated_prefixes(
    bindings: usize,
    elements: usize,
    source: StanzaNamespace,
    target: StanzaNamespace,
    derive: bool,
) -> TestResult<Shape> {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let mut context = chain(&mut arena, source.as_str(), "ns", bindings - 1)?;
    context.bind("s", source.as_str(), &mut arena)?;
    let mut inner = context;
    inner.bind("", "urn:a", &mut arena)?;
    let mut leaves = Vec::new();
    for _ in 0..elements {
        leaves.push(element(
            &mut arena,
            "b",
            source.as_str(),
            inner,
            &[],
            Vec::new(),
        )?);
    }
    let wrapper = element(&mut arena, "x", source.as_str(), inner, &[], leaves)?;
    let children = if source == StanzaNamespace::Client {
        vec![element(
            &mut arena,
            "a",
            source.as_str(),
            context,
            &[],
            vec![wrapper],
        )?]
    } else {
        vec![wrapper]
    };
    let mut shape = stanza(arena, source, context, children, target)?;
    if derive {
        shape.stanza = shape.stanza.rescope_derive_in(target, &mut shape.arena)?;
    }
    Ok(shape)
}

fn foreign_leaves_after_rescoping(bindings: usize, elements: usize) -> TestResult<Shape> {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let context = chain(&mut arena, SERVER_NAMESPACE, "p", bindings)?;
    let mut children = Vec::new();
    for _ in 0..elements {
        let mut leaf = context;
        leaf.bind("q", "urn:q", &mut arena)?;
        children.push(element(&mut arena, "l", "urn:q", leaf, &[], Vec::new())?);
    }
    let mut shape = stanza(
        arena,
        StanzaNamespace::Server,
        context,
        children,
        StanzaNamespace::Client,
    )?;
    shape.stanza = shape
        .stanza
        .rescope_derive_in(StanzaNamespace::Client, &mut shape.arena)?;
    Ok(shape)
}

fn long_uri(bindings: usize, elements: usize, length: usize) -> TestResult<Shape> {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let uri = format!("urn:long:{}", "n".repeat(length));
    let mut context = chain(&mut arena, CLIENT_NAMESPACE, "p", bindings)?;
    context.bind("long", &uri, &mut arena)?;
    let stored = context
        .namespace_of("long", &arena)?
        .ok_or("missing binding")?;
    let mut children = Vec::new();
    for _ in 0..elements {
        let frame = ElementFrame::with_namespace("a", stored, &mut arena)?;
        let mut frame = frame;
        frame.set_namespaces(context);
        children.push(frame.finish(&mut arena)?);
    }
    stanza(
        arena,
        StanzaNamespace::Client,
        context,
        children,
        StanzaNamespace::Client,
    )
}

fn measure(shape: &Shape) -> TestResult<Work> {
    let view = shape.stanza.resolve(&shape.arena)?;
    OPERATIONS.with(|operations| operations.set(0));
    COMPARED_BYTES.with(|bytes| bytes.set(0));
    let mut counter = Counter(0);
    ALLOCATIONS.with(|total| total.set(0));
    view.write_xml_as(shape.target, &mut counter)?;
    let allocations = ALLOCATIONS.with(Cell::get);
    let mut asynchronous = Vec::new();
    futures_executor::block_on(view.write_xml_async_as(shape.target, &mut asynchronous))?;
    assert_eq!(asynchronous.len(), counter.0);
    Ok(Work {
        operations: OPERATIONS.with(std::cell::Cell::get),
        compared: COMPARED_BYTES.with(std::cell::Cell::get),
        output: counter.0,
        allocations,
    })
}

fn assert_linear(
    shape: &str,
    build: impl Fn(usize, usize) -> TestResult<Shape>,
    per_element: usize,
) -> TestResult {
    let mut marginals = Vec::new();
    for bindings in LIMITS {
        let small = measure(&build(bindings, SMALL)?)?;
        let large = measure(&build(bindings, LARGE)?)?;
        assert!(small.operations >= SMALL, "{shape}: {small:?}");
        let extra = large.operations - small.operations;
        assert!(
            extra <= (LARGE - SMALL) * per_element,
            "{shape} at {bindings}: {small:?} {large:?}"
        );
        assert!(
            large.operations <= large.output,
            "{shape} at {bindings}: {large:?}"
        );
        marginals.push(extra);
    }
    assert_eq!(marginals[0], marginals[1], "{shape}: {marginals:?}");
    Ok(())
}

#[test]
fn writing_prefixed_attributes_costs_the_same_per_element_at_any_chain_length() -> TestResult {
    assert_linear("prefixed attributes", prefixed_attributes, 30)
}

#[test]
fn writing_a_binding_per_leaf_costs_the_same_per_element_at_any_chain_length() -> TestResult {
    assert_linear("binding per leaf", binding_per_leaf, 16)
}

#[test]
fn writing_generated_prefixes_costs_the_same_per_element_at_any_chain_length() -> TestResult {
    for (name, source, target, derive) in [
        (
            "rescoped on write to client",
            StanzaNamespace::Server,
            StanzaNamespace::Client,
            false,
        ),
        (
            "derived to client",
            StanzaNamespace::Server,
            StanzaNamespace::Client,
            true,
        ),
        (
            "rescoped on write to server",
            StanzaNamespace::Client,
            StanzaNamespace::Server,
            false,
        ),
    ] {
        assert_linear(
            name,
            |bindings, elements| generated_prefixes(bindings, elements, source, target, derive),
            10,
        )?;
    }
    Ok(())
}

#[test]
fn writing_foreign_leaves_after_rescoping_costs_the_same_per_element_at_any_chain_length()
-> TestResult {
    assert_linear("foreign leaves", foreign_leaves_after_rescoping, 26)
}

#[test]
fn writing_a_long_uri_does_not_compare_or_hash_it_per_element() -> TestResult {
    let mut compared = Vec::new();
    for elements in [SMALL, LARGE] {
        for length in [1000, 100_000] {
            let work = measure(&long_uri(64, elements, length)?)?;
            compared.push((elements, length, work.compared));
        }
    }
    for (_, length, bytes) in &compared {
        assert!(*bytes <= 4 * length, "{compared:?}");
    }
    Ok(())
}

#[derive(Clone, Copy, Default)]
struct Small {
    foreign: bool,
    empty_context: bool,
    derive: bool,
    root_own: usize,
    child_declarations: usize,
}

fn small_stanza(shape: Small) -> TestResult<Shape> {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let source = if shape.derive {
        StanzaNamespace::Server
    } else {
        StanzaNamespace::Client
    };
    let mut context = NamespaceContext::default();
    context.bind("", source.as_str(), &mut arena)?;
    context.bind("stream", crate::stanza::STREAM_NAMESPACE, &mut arena)?;
    for index in 0..shape.root_own {
        context.bind(
            &format!("r{index}"),
            &format!("urn:test:r{index}"),
            &mut arena,
        )?;
    }
    let mut children = vec![element(
        &mut arena,
        "body",
        source.as_str(),
        context,
        &[],
        Vec::new(),
    )?];
    if shape.child_declarations > 0 {
        let mut inner = context;
        for index in 0..shape.child_declarations {
            inner.bind(
                &format!("c{index}"),
                &format!("urn:test:c{index}"),
                &mut arena,
            )?;
        }
        children.push(element(
            &mut arena,
            "c",
            source.as_str(),
            inner,
            &[],
            Vec::new(),
        )?);
    }
    if shape.foreign {
        let mut inner = context;
        inner.bind("", "urn:test:foreign", &mut arena)?;
        children.push(element(
            &mut arena,
            "x",
            "urn:test:foreign",
            inner,
            &[],
            Vec::new(),
        )?);
    }
    if shape.empty_context {
        children.push(element(
            &mut arena,
            "stanza-id",
            "urn:xmpp:sid:0",
            NamespaceContext::default(),
            &[],
            Vec::new(),
        )?);
    }
    let target = StanzaNamespace::Client;
    let mut stanza = stanza(arena, source, context, children, target)?;
    if shape.derive {
        stanza.stanza = stanza.stanza.rescope_derive_in(target, &mut stanza.arena)?;
    }
    Ok(stanza)
}

#[test]
fn writing_small_stanzas_allocates_nothing() -> TestResult {
    let plain = Small::default();
    for (label, shape) in [
        ("plain", plain),
        (
            "foreign child",
            Small {
                foreign: true,
                derive: true,
                ..plain
            },
        ),
        (
            "empty context child",
            Small {
                empty_context: true,
                ..plain
            },
        ),
        (
            "foreign and empty context children",
            Small {
                foreign: true,
                empty_context: true,
                derive: true,
                ..plain
            },
        ),
        (
            "child with four declarations",
            Small {
                child_declarations: 4,
                ..plain
            },
        ),
        (
            "derived child with four declarations",
            Small {
                child_declarations: 4,
                derive: true,
                foreign: true,
                ..plain
            },
        ),
        (
            "root with two own declarations",
            Small {
                root_own: 2,
                ..plain
            },
        ),
        (
            "eight bindings in scope",
            Small {
                root_own: 4,
                child_declarations: 2,
                ..plain
            },
        ),
    ] {
        let work = measure(&small_stanza(shape)?)?;
        assert_eq!(work.allocations, 0, "{label}");
    }
    Ok(())
}

fn same_length_uris(elements: usize, length: usize) -> TestResult<Shape> {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let default = format!("urn:long:{}a", "n".repeat(length));
    let other = format!("urn:long:{}b", "n".repeat(length));
    let mut context = NamespaceContext::default();
    context.bind("", CLIENT_NAMESPACE, &mut arena)?;
    let mut inner = context;
    inner.bind("", &default, &mut arena)?;
    inner.bind("p", &other, &mut arena)?;
    let stored = inner.namespace_of("p", &arena)?.ok_or("missing binding")?;
    let mut leaves = Vec::new();
    for _ in 0..elements {
        let mut frame = ElementFrame::with_namespace("y", stored, &mut arena)?;
        frame.set_namespaces(inner);
        leaves.push(frame.finish(&mut arena)?);
    }
    let wrapper = element(&mut arena, "x", &default, inner, &[], leaves)?;
    stanza(
        arena,
        StanzaNamespace::Client,
        context,
        vec![wrapper],
        StanzaNamespace::Client,
    )
}

#[test]
fn writing_equal_length_uris_does_not_compare_them_per_element() -> TestResult {
    let mut compared = Vec::new();
    for elements in [SMALL, LARGE] {
        for length in [1000, 100_000] {
            let shape = same_length_uris(elements, length)?;
            let work = measure(&shape)?;
            let mut text = String::new();
            shape.stanza.resolve(&shape.arena)?.write_xml(&mut text)?;
            assert_eq!(text.matches("<p:y/>").count(), elements);
            compared.push((elements, length, work.compared));
        }
    }
    for (_, length, bytes) in &compared {
        assert!(*bytes <= 16 * length, "{compared:?}");
    }
    Ok(())
}

#[test]
fn the_written_extent_counts_the_declarations_kept_in_scope() -> TestResult {
    let plain = Small::default();
    for (shape, expected) in [
        (plain, 2),
        (
            Small {
                root_own: 4,
                ..plain
            },
            6,
        ),
        (
            Small {
                root_own: 4,
                child_declarations: 2,
                ..plain
            },
            8,
        ),
        (
            Small {
                foreign: true,
                ..plain
            },
            3,
        ),
        (
            Small {
                empty_context: true,
                ..plain
            },
            3,
        ),
        (
            Small {
                child_declarations: 3,
                foreign: true,
                ..plain
            },
            5,
        ),
    ] {
        let built = small_stanza(shape)?;
        let extent = built
            .stanza
            .resolve(&built.arena)?
            .written_extent_as(built.target, usize::MAX)?;
        assert_eq!(extent.declarations, expected);
        assert_eq!(
            Some(extent.len),
            built
                .stanza
                .resolve(&built.arena)?
                .written_len_as(built.target, usize::MAX)
                .ok()
        );
    }
    Ok(())
}
