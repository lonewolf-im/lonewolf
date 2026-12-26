// SPDX-License-Identifier: Apache-2.0

use std::error::Error;
use std::num::NonZeroUsize;

use futures_executor::block_on;
use lonewolf_util::arena::{Arena, ArenaConfig, GlobalChunkAllocator};
use lonewolf_xmpp::parser::{Parsed, ParserConfig, parse_element};
use lonewolf_xmpp::stanza::{Element, ElementRef, NodeRef, XML_NAMESPACE};

use super::{
    Bookmark, Change, LEGACY_NAMESPACE, ListError, ListMode, NATIVE_NODE, NativePayload,
    import_rooms, legacy_changes, legacy_view, native_payload, read_legacy, read_native,
};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type TestArena = Arena<GlobalChunkAllocator>;
type Document = Parsed<Element, GlobalChunkAllocator>;

const COUNCIL: &str = "council@conference.underhill.org";
const NO_ELEMENT: Option<&ElementRef<'static, TestArena>> = None;

fn arena() -> TestResult<TestArena> {
    Ok(Arena::try_new(ArenaConfig::default())?)
}

fn parse(xml: &str) -> TestResult<Document> {
    Ok(block_on(parse_element(
        xml.as_bytes(),
        ParserConfig {
            max_stanza_bytes: NonZeroUsize::new(1_048_576).ok_or("zero maximum")?,
            arena: ArenaConfig::default(),
        },
        GlobalChunkAllocator,
    ))?)
}

fn root(document: &Document) -> TestResult<ElementRef<'_, TestArena>> {
    Ok(document.value().resolve(document.arena())?)
}

fn storage(children: &str) -> TestResult<Document> {
    parse(&format!(
        "<storage xmlns='storage:bookmarks'>{children}</storage>"
    ))
}

fn written(element: Element, arena: &TestArena) -> TestResult<Document> {
    let mut xml = String::new();
    element.resolve(arena)?.write_xml(&mut xml)?;
    parse(&xml)
}

fn elements<'a>(element: &ElementRef<'a, TestArena>) -> TestResult<Vec<ElementRef<'a, TestArena>>> {
    let mut elements = Vec::new();
    for node in element.children()? {
        if let NodeRef::Element(child) = node? {
            elements.push(child);
        }
    }
    Ok(elements)
}

fn room(jid: &str) -> Bookmark<'_> {
    Bookmark {
        jid,
        name: None,
        autojoin: false,
        nick: None,
        password: None,
    }
}

fn conferences(names: &[(String, String)]) -> String {
    names
        .iter()
        .map(|(jid, name)| format!("<conference jid='{jid}' name='{name}'/>"))
        .collect()
}

#[test]
fn a_legacy_list_gives_its_rooms_in_order_and_its_other_children_apart() -> TestResult {
    let document = parse(
        "<storage xmlns='storage:bookmarks'>
          <conference name='Council of Oberon' autojoin='true' jid='council@conference.underhill.org'>
            <nick>Puck</nick>
          </conference>
          <url name='Complete Works of Shakespeare' url='http://the-tech.mit.edu/Shakespeare/'/>
          <conference jid='orchard@conference.underhill.org'><password>hollow</password></conference>
        </storage>",
    )?;
    let list = read_legacy(&root(&document)?, ListMode::Strict)?;
    assert_eq!(
        list.rooms(),
        [
            Bookmark {
                name: Some("Council of Oberon"),
                autojoin: true,
                nick: Some("Puck"),
                ..room(COUNCIL)
            },
            Bookmark {
                password: Some("hollow"),
                ..room("orchard@conference.underhill.org")
            },
        ]
    );
    let others: Vec<_> = list.others().iter().map(ElementRef::name).collect();
    assert_eq!(others, ["url"]);
    assert_eq!(list.skipped(), 0);
    Ok(())
}

#[test]
fn only_elements_of_the_format_namespace_are_read() -> TestResult {
    let document = storage(
        "<conference xmlns='urn:example' jid='foreign@example.org'/>
         <conference jid='a@example.org'><nick xmlns='urn:example'>x</nick>\
         <password xmlns='urn:example'>y</password></conference>",
    )?;
    let list = read_legacy(&root(&document)?, ListMode::Strict)?;
    assert_eq!(list.rooms(), [room("a@example.org")]);
    assert_eq!(list.others().len(), 1);
    Ok(())
}

#[test]
fn another_element_is_not_a_legacy_list() -> TestResult {
    for xml in [
        "<storage xmlns='urn:example'/>",
        "<conference xmlns='storage:bookmarks'/>",
    ] {
        let document = parse(xml)?;
        let result = read_legacy(&root(&document)?, ListMode::Lenient);
        assert_eq!(result.err(), Some(ListError::NotALegacyList), "{xml}");
    }
    Ok(())
}

#[test]
fn autojoin_is_true_only_for_its_two_true_spellings() -> TestResult {
    for (attribute, expected) in [
        (" autojoin='1'", true),
        (" autojoin='true'", true),
        (" autojoin='0'", false),
        (" autojoin='false'", false),
        ("", false),
    ] {
        let document = storage(&format!("<conference jid='{COUNCIL}'{attribute}/>"))?;
        let list = read_legacy(&root(&document)?, ListMode::Strict)?;
        assert_eq!(list.rooms()[0].autojoin, expected, "{attribute}");

        let document = parse(&format!("<conference xmlns='{NATIVE_NODE}'{attribute}/>"))?;
        let item = read_native(COUNCIL, &root(&document)?)?;
        assert_eq!(item.autojoin, expected, "{attribute}");
    }
    Ok(())
}

fn round_trip(legacy: &Document) -> TestResult<(Document, Document)> {
    let list = read_legacy(&root(legacy)?, ListMode::Strict)?;
    let mut payloads = Vec::new();
    for room in list.rooms() {
        payloads.push((room.jid, parse(&native_payload(room, None)?)?));
    }
    let mut items = Vec::new();
    for (id, payload) in &payloads {
        items.push(read_native(id, &root(payload)?)?);
    }
    assert_eq!(items, list.rooms());
    let mut views = arena()?;
    let view = legacy_view(items, NO_ELEMENT, &mut views)?;
    let view = written(view, &views)?;
    let again = read_legacy(&root(&view)?, ListMode::Strict)?;
    assert_eq!(again.rooms(), list.rooms());
    let (_, first) = payloads.into_iter().next().ok_or("no room")?;
    Ok((first, view))
}

#[test]
fn a_missing_nick_and_an_empty_nick_both_survive_a_round_trip() -> TestResult {
    for (children, expected) in [
        ("", None),
        ("<nick/>", Some("")),
        ("<nick></nick>", Some("")),
        ("<nick>Puck</nick>", Some("Puck")),
    ] {
        let legacy = storage(&format!(
            "<conference jid='{COUNCIL}'>{children}</conference>"
        ))?;
        let list = read_legacy(&root(&legacy)?, ListMode::Strict)?;
        assert_eq!(list.rooms()[0].nick, expected, "{children}");

        let (_, view) = round_trip(&legacy)?;
        let view = read_legacy(&root(&view)?, ListMode::Strict)?;
        assert_eq!(view.rooms()[0].nick, expected, "{children}");
    }
    Ok(())
}

#[test]
fn a_nick_or_password_that_holds_elements_is_not_carried() -> TestResult {
    let document = storage(&format!(
        "<conference jid='{COUNCIL}'><nick><b/></nick><password>a<b/>c</password></conference>"
    ))?;
    let list = read_legacy(&root(&document)?, ListMode::Strict)?;
    assert_eq!(list.rooms(), [room(COUNCIL)]);
    Ok(())
}

#[test]
fn the_native_payload_and_the_view_have_the_shape_of_their_formats() -> TestResult {
    let legacy = storage(&format!(
        "<conference name='Council of Oberon' autojoin='1' jid='{COUNCIL}'>\
         <nick>Puck</nick><password>hollow</password><x xmlns='urn:example'/></conference>"
    ))?;
    let (payload, view) = round_trip(&legacy)?;

    let payload = root(&payload)?;
    assert_eq!(
        (payload.name(), payload.namespace()),
        ("conference", NATIVE_NODE)
    );
    assert_eq!(payload.attributes()?.count(), 4);
    assert_eq!(payload.attribute("autojoin", "")?, Some("true"));
    let children: Vec<_> = elements(&payload)?
        .iter()
        .map(|child| (child.name(), child.namespace()))
        .collect();
    assert_eq!(children, [("nick", NATIVE_NODE), ("password", NATIVE_NODE)]);

    let view = root(&view)?;
    assert_eq!(
        (view.name(), view.namespace()),
        ("storage", LEGACY_NAMESPACE)
    );
    let conference = view
        .child("conference", LEGACY_NAMESPACE)?
        .ok_or("no conference")?;
    assert_eq!(conference.attribute("jid", "")?, Some(COUNCIL));
    assert_eq!(conference.attribute("autojoin", "")?, Some("true"));
    Ok(())
}

#[test]
fn an_unset_name_and_a_false_autojoin_are_left_out() -> TestResult {
    assert_eq!(
        native_payload(&room(COUNCIL), None)?,
        r#"<conference xmlns="urn:xmpp:bookmarks:1" xml:lang="" xml:space="default"/>"#
    );
    Ok(())
}

#[test]
fn strict_mode_refuses_a_room_without_an_address_and_lenient_mode_counts_it() -> TestResult {
    for conference in ["<conference name='a'/>", "<conference jid=''/>"] {
        let document = storage(conference)?;
        let result = read_legacy(&root(&document)?, ListMode::Strict);
        assert_eq!(
            result.err(),
            Some(ListError::MissingAddress),
            "{conference}"
        );
    }
    let document = storage(&format!(
        "<conference name='a'/><conference jid='{COUNCIL}'/><conference jid=''/>"
    ))?;
    let list = read_legacy(&root(&document)?, ListMode::Lenient)?;
    assert_eq!(list.rooms(), [room(COUNCIL)]);
    assert_eq!(list.skipped(), 2);
    Ok(())
}

#[test]
fn a_repeated_address_keeps_only_the_last_room() -> TestResult {
    let document = storage(
        "<conference jid='a@example.org' name='first' autojoin='true'><nick>one</nick></conference>
         <conference jid='b@example.org'/>
         <conference jid='a@example.org' name='last'/>",
    )?;
    let list = read_legacy(&root(&document)?, ListMode::Strict)?;
    assert_eq!(
        list.rooms(),
        [
            room("b@example.org"),
            Bookmark {
                name: Some("last"),
                ..room("a@example.org")
            },
        ]
    );
    Ok(())
}

/// The `<extensions/>` that a parser finds in a payload.
fn extensions(payload: &Document) -> TestResult<Option<String>> {
    let Some(extensions) = root(payload)?.child("extensions", NATIVE_NODE)? else {
        return Ok(None);
    };
    let mut xml = String::new();
    extensions.write_xml(&mut xml)?;
    Ok(Some(xml))
}

#[test]
fn a_new_payload_keeps_the_extensions_of_the_old_one() -> TestResult {
    let new = [
        room(COUNCIL),
        Bookmark {
            name: Some("a \"new\" <name>"),
            nick: Some(""),
            password: Some("<&>"),
            ..room(COUNCIL)
        },
    ];
    let nested = "<extensions><nick>no</nick><password>no</password></extensions><nick>no</nick>";
    for old in [
        "<conference xmlns='N' name='old'><nick>old</nick><extensions><x xmlns='urn:x' flag='1'><y>kept</y></x></extensions></conference>",
        "<conference xmlns='N' xmlns:e='urn:\"e' xml:lang='es'><extensions><e:x e:a='1' b='e:q'>&lt;&#x9;</e:x></extensions><nick>old</nick></conference>",
        "<conference xmlns='N'><extensions xmlns:e='urn:&quot;e'><e:x xmlns:e='urn:f'/><e:y/></extensions></conference>",
        "<b:conference xmlns='urn:x' xmlns:b='N'><b:nick>old</b:nick><b:extensions><x/><b:nick>no</b:nick></b:extensions></b:conference>",
        "<conference xmlns='N'><extensions>NESTED</extensions><password>old</password></conference>",
        "<conference xmlns='N'><extensions xmlns='urn:x'/><extensions/><extensions><x/></extensions></conference>",
        "<conference xmlns='N'><nick><b/></nick><nick>second</nick><x>NESTED</x></conference>",
        "<conference xmlns='N' name=\"it's\" autojoin='1'/>",
    ] {
        let old = old.replace("'N'", &format!("'{NATIVE_NODE}'"));
        let old = old.replace("NESTED", nested);
        let (payload, parsed) = (NativePayload::read(&old)?, parse(&old)?);
        let shared = payload.shared_fields();
        assert!(!shared.contains("<b/>"), "a nick with elements has no text");
        let shared = parse(&shared)?;
        let (shared, parsed_root) = (root(&shared)?, root(&parsed)?);
        assert!(shared.child("extensions", NATIVE_NODE)?.is_none());
        assert_eq!(
            read_native(COUNCIL, &shared)?,
            read_native(COUNCIL, &parsed_root)?,
            "{old}"
        );
        for new in &new {
            let written = parse(&native_payload(new, Some(&payload))?)?;
            let written_root = root(&written)?;
            assert_eq!(read_native(COUNCIL, &written_root)?, *new, "{old}");
            assert_eq!(extensions(&written)?, extensions(&parsed)?, "{old}");
            let lang = written_root.attribute("lang", XML_NAMESPACE)?;
            assert_eq!(lang, parsed_root.attribute("lang", XML_NAMESPACE)?);
        }
    }
    Ok(())
}

#[test]
fn a_payload_with_broken_markup_is_an_error() {
    for broken in [
        "",
        "text",
        "<conference",
        "<conference>",
        "<conference><extensions></conference>",
        "<conference><extensions><a></b></extensions></conference>",
        "<conference><extensions><!-- --></extensions></conference>",
        "<conference/> ",
        "<conference></conference><conference/>",
        "<x:conference/>",
        "<conference><x:nick/></conference>",
    ] {
        assert!(NativePayload::read(broken).is_err(), "{broken}");
    }
}

#[test]
fn a_native_item_with_another_payload_is_a_room_with_no_fields() -> TestResult {
    for xml in [
        "<other xmlns='urn:xmpp:bookmarks:1' name='a' autojoin='true'><extensions/></other>",
        "<conference xmlns='storage:bookmarks' name='a' autojoin='true'><nick>n</nick></conference>",
    ] {
        let document = parse(xml)?;
        assert_eq!(
            read_native(COUNCIL, &root(&document)?)?,
            room(COUNCIL),
            "{xml}"
        );
        let payload = native_payload(&room(COUNCIL), Some(&NativePayload::read(xml)?))?;
        assert_eq!(payload, native_payload(&room(COUNCIL), None)?);
    }
    Ok(())
}

#[test]
fn the_view_lists_the_native_items_and_keeps_only_other_stored_children() -> TestResult {
    let stored = storage(
        "<url name='Works' url='http://example.org/'/><conference jid='stored@example.org'/>",
    )?;
    let items = [
        room("a@example.org"),
        room("b@example.org"),
        room("c@example.org"),
    ];
    let mut arena = arena()?;
    let view = legacy_view(items, Some(&root(&stored)?), &mut arena)?;
    let view = written(view, &arena)?;
    let children = elements(&root(&view)?)?;
    let shape: Vec<_> = children
        .iter()
        .map(|child| Ok((child.name(), child.attribute("jid", "")?)))
        .collect::<TestResult<_>>()?;
    assert_eq!(
        shape,
        [
            ("conference", Some("a@example.org")),
            ("conference", Some("b@example.org")),
            ("conference", Some("c@example.org")),
            ("url", None),
        ]
    );
    assert_eq!(children[3].namespace(), LEGACY_NAMESPACE);
    assert_eq!(children[3].attribute("name", "")?, Some("Works"));
    Ok(())
}

#[test]
fn a_view_writes_the_other_elements_as_the_list_does() -> TestResult {
    let others = r#"<x:note xmlns:x="urn:x" x:for="a"/>"#;
    let shared = r#"<x:note x:for="a"/><x:note><n xmlns="urn:n"/></x:note><url name="Works"/>"#;
    for (declared, others) in [("", others), (r#" xmlns:x="urn:x""#, shared)] {
        let head = format!(r#"<storage{declared} xmlns="{LEGACY_NAMESPACE}""#);
        let list = format!(r#"{head} xml:lang="en"><conference jid="b@r"/> {others}</storage>"#);
        let list = parse(&list)?;
        let mut arena = arena()?;
        let view = legacy_view([room("a@r")], Some(&root(&list)?), &mut arena)?;
        let mut xml = String::new();
        view.resolve(&arena)?.write_xml(&mut xml)?;
        assert_eq!(
            xml,
            format!(r#"{head}><conference jid="a@r"/>{others}</storage>"#)
        );
    }
    Ok(())
}

#[test]
fn a_legacy_write_adds_replaces_and_removes_only_what_differs() -> TestResult {
    let jids: Vec<String> = (0..10)
        .map(|index| format!("{index}@example.org"))
        .collect();
    let items: Vec<_> = jids
        .iter()
        .map(|jid| Bookmark {
            name: Some("room"),
            ..room(jid)
        })
        .collect();
    let mut entries: Vec<_> = jids
        .iter()
        .map(|jid| (jid.clone(), "room".to_owned()))
        .collect();
    entries[4].1 = "renamed".to_owned();
    let renamed = Change::Replace(Bookmark {
        name: Some("renamed"),
        ..room(&jids[4])
    });

    let document = storage(&conferences(&entries))?;
    let list = read_legacy(&root(&document)?, ListMode::Strict)?;
    let write = legacy_changes(&list, &items);
    assert_eq!(write.changes, [renamed]);
    assert_eq!(write.unchanged, 9);

    entries.remove(7);
    let document = storage(&conferences(&entries))?;
    let list = read_legacy(&root(&document)?, ListMode::Strict)?;
    let write = legacy_changes(&list, &items);
    assert_eq!(write.changes, [renamed, Change::Remove(&jids[7])]);
    assert_eq!(write.unchanged, 8);

    let document = storage("")?;
    let list = read_legacy(&root(&document)?, ListMode::Strict)?;
    let write = legacy_changes(&list, &items);
    let removed: Vec<_> = jids.iter().map(|jid| Change::Remove(jid)).collect();
    assert_eq!(write.changes, removed);
    assert_eq!(write.unchanged, 0);
    Ok(())
}

#[test]
fn a_legacy_write_orders_changes_by_list_then_removes_in_item_order() -> TestResult {
    let document = storage(
        "<conference jid='new@example.org'/><conference jid='b@example.org' autojoin='true'/>",
    )?;
    let list = read_legacy(&root(&document)?, ListMode::Strict)?;
    let items = [
        room("a@example.org"),
        room("b@example.org"),
        room("c@example.org"),
    ];
    assert_eq!(
        legacy_changes(&list, &items).changes,
        [
            Change::Add(room("new@example.org")),
            Change::Replace(Bookmark {
                autojoin: true,
                ..room("b@example.org")
            }),
            Change::Remove("a@example.org"),
            Change::Remove("c@example.org"),
        ]
    );
    Ok(())
}

#[test]
fn another_spelling_of_autojoin_is_not_a_replacement() -> TestResult {
    for (stored, written) in [("true", "1"), ("false", "0")] {
        let item = parse(&format!(
            "<conference xmlns='{NATIVE_NODE}' autojoin='{stored}'/>"
        ))?;
        let item = read_native(COUNCIL, &root(&item)?)?;
        let document = storage(&format!(
            "<conference jid='{COUNCIL}' autojoin='{written}'/>"
        ))?;
        let list = read_legacy(&root(&document)?, ListMode::Strict)?;
        let write = legacy_changes(&list, &[item]);
        assert!(write.changes.is_empty(), "{stored} {written}");
        assert_eq!(write.unchanged, 1);
    }
    Ok(())
}

#[test]
fn an_import_gives_the_rooms_without_a_native_item() -> TestResult {
    let document = storage(
        "<conference jid='a@example.org'/><conference/><conference jid='b@example.org'/>
         <conference jid='c@example.org'/>",
    )?;
    let list = read_legacy(&root(&document)?, ListMode::Lenient)?;
    let import = import_rooms(&list, ["b@example.org"]);
    assert_eq!(import.rooms, [room("a@example.org"), room("c@example.org")]);
    assert_eq!(import.skipped, 1);
    Ok(())
}

#[test]
fn markup_characters_in_a_field_survive_a_round_trip() -> TestResult {
    let text = "a<b>&amp; \"quoted\" 'single'";
    let escaped = "a&lt;b&gt;&amp;amp; &quot;quoted&quot; &apos;single&apos;";
    let legacy = storage(&format!(
        "<conference jid='{COUNCIL}' name='{escaped}'>\
         <nick>{escaped}</nick><password>{escaped}</password></conference>"
    ))?;
    let (_, view) = round_trip(&legacy)?;
    let view = read_legacy(&root(&view)?, ListMode::Strict)?;
    assert_eq!(
        view.rooms(),
        [Bookmark {
            name: Some(text),
            nick: Some(text),
            password: Some(text),
            ..room(COUNCIL)
        }]
    );
    Ok(())
}

#[test]
fn debug_output_omits_what_names_or_opens_a_room() {
    let bookmark = Bookmark {
        name: Some("private name"),
        autojoin: true,
        nick: Some("private nick"),
        password: Some("private password"),
        ..room(COUNCIL)
    };
    assert_eq!(format!("{bookmark:?}"), "Bookmark { autojoin: true, .. }");
    let changes = [
        Change::Add(bookmark),
        Change::Replace(bookmark),
        Change::Remove(COUNCIL),
    ];
    assert_eq!(format!("{changes:?}"), "[Add(..), Replace(..), Remove(..)]");
}
