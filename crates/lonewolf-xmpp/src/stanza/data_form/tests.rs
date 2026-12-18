// SPDX-License-Identifier: Apache-2.0

use lonewolf_util::arena::{Arena, ArenaConfig};

use super::{
    FORM_TYPE, FieldType, FormError, NAMESPACE, boolean, boolean_value, field_in, form_type,
    form_type_in, option_in, read_submit, single, value_in,
};
use crate::stanza::{BuildError, Element};

type TestResult = Result<(), Box<dyn std::error::Error>>;
type Fields = Vec<(String, Vec<String>)>;

const FORM: &str = "urn:example:form";

fn xml(element: Element, arena: &Arena) -> Result<String, Box<dyn std::error::Error>> {
    let mut output = String::new();
    element.resolve(arena)?.write_xml(&mut output)?;
    Ok(output)
}

fn field(
    var: &str,
    kind: Option<&str>,
    values: &[&str],
    arena: &mut Arena,
) -> Result<Element, BuildError> {
    let values = values
        .iter()
        .map(|value| value_in(value, arena))
        .collect::<Result<Vec<_>, _>>()?;
    let mut field = Element::builder_in("field", NAMESPACE, arena)?.attribute("var", "", var)?;
    if let Some(kind) = kind {
        field = field.attribute("type", "", kind)?;
    }
    for value in values {
        field = field.child(value)?;
    }
    field.build()
}

fn read(children: &[Element], arena: &mut Arena) -> Result<Result<Fields, FormError>, BuildError> {
    let mut form = Element::builder_in("x", NAMESPACE, arena)?.attribute("type", "", "submit")?;
    for child in children {
        form = form.child(*child)?;
    }
    let form = form.build()?;
    let form = form.resolve(&*arena)?;
    let mut fields = Fields::new();
    let read = read_submit(&form, FORM, |var, values| {
        fields.push((
            var.to_owned(),
            values.iter().map(|value| (*value).to_owned()).collect(),
        ));
        Ok(())
    });
    Ok(read.map(|()| fields))
}

fn fields(entries: &[(&str, &[&str])]) -> Fields {
    entries
        .iter()
        .map(|(var, values)| {
            (
                (*var).to_owned(),
                values.iter().map(|value| (*value).to_owned()).collect(),
            )
        })
        .collect()
}

#[test]
fn booleans_accept_both_spellings_and_nothing_else() {
    for (value, expected) in [
        ("0", Some(false)),
        ("false", Some(false)),
        ("1", Some(true)),
        ("true", Some(true)),
        ("", None),
        ("True", None),
        ("yes", None),
        (" 1", None),
    ] {
        assert_eq!(boolean(value), expected, "{value:?}");
    }
    assert_eq!(boolean_value(true), "1");
    assert_eq!(boolean_value(false), "0");
}

#[test]
fn single_valued_field_has_at_most_one_value() {
    assert_eq!(single(&[]), Ok(""));
    assert_eq!(single(&["a"]), Ok("a"));
    assert_eq!(single(&["a", "b"]), Err(FormError::Malformed));
}

#[test]
fn submitted_fields_are_read_in_order_without_the_form_type() -> TestResult {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let form_type = form_type_in(FORM, &mut arena)?;
    let one = field("one", None, &["a"], &mut arena)?;
    let two = field("two", Some("list-multi"), &["b", "c"], &mut arena)?;
    let none = field("none", None, &[], &mut arena)?;
    let empty = Element::builder_in("value", NAMESPACE, &mut arena)?.build()?;
    let foreign = Element::builder_in("value", "urn:example:other", &mut arena)?
        .text("ignored")?
        .build()?;
    let mixed = Element::builder_in("field", NAMESPACE, &mut arena)?
        .attribute("var", "", "mixed")?
        .child(empty)?
        .child(foreign)?
        .build()?;
    let title = Element::builder_in("title", NAMESPACE, &mut arena)?
        .text("ignored")?
        .build()?;
    let fixed = Element::builder_in("field", NAMESPACE, &mut arena)?
        .attribute("type", "", "fixed")?
        .build()?;
    let other = Element::builder_in("field", "urn:example:other", &mut arena)?
        .attribute("var", "", "other")?
        .build()?;
    assert_eq!(
        read(
            &[title, one, form_type, fixed, two, other, none, mixed],
            &mut arena
        )?,
        Ok(fields(&[
            ("one", &["a"]),
            ("two", &["b", "c"]),
            ("none", &[]),
            ("mixed", &[""]),
        ]))
    );
    Ok(())
}

#[test]
fn form_type_must_match_and_have_one_value() -> TestResult {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    assert_eq!(read(&[], &mut arena)?, Ok(Fields::new()));
    let untyped = field(FORM_TYPE, None, &[FORM], &mut arena)?;
    assert_eq!(read(&[untyped], &mut arena)?, Ok(Fields::new()));
    let hidden = form_type_in(FORM, &mut arena)?;
    assert_eq!(read(&[hidden], &mut arena)?, Ok(Fields::new()));
    let visible = field(FORM_TYPE, Some("text-single"), &[FORM], &mut arena)?;
    assert_eq!(read(&[visible], &mut arena)?, Ok(Fields::new()));
    for values in [&["urn:example:another"][..], &[], &[FORM, FORM]] {
        for kind in ["hidden", "text-single"] {
            let other = field(FORM_TYPE, Some(kind), values, &mut arena)?;
            assert_eq!(
                read(&[other], &mut arena)?,
                Err(FormError::Malformed),
                "{kind} {values:?}"
            );
        }
    }
    Ok(())
}

fn named_type(
    kind: &str,
    children: &[Element],
    arena: &mut Arena,
) -> Result<Result<Option<String>, FormError>, BuildError> {
    let mut form = Element::builder_in("x", NAMESPACE, arena)?.attribute("type", "", kind)?;
    for child in children {
        form = form.child(*child)?;
    }
    let form = form.build()?;
    let form = form.resolve(&*arena)?;
    Ok(form_type(&form).map(|named| named.map(str::to_owned)))
}

#[test]
fn form_type_is_read_alone_and_must_be_single() -> TestResult {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    assert_eq!(named_type("form", &[], &mut arena)?, Ok(None));
    let untyped = field(FORM_TYPE, None, &[FORM], &mut arena)?;
    let hidden = form_type_in(FORM, &mut arena)?;
    let markup = Element::builder_in("b", "urn:example:markup", &mut arena)?.build()?;
    let value = Element::builder_in("value", NAMESPACE, &mut arena)?
        .child(markup)?
        .build()?;
    let nested = Element::builder_in("field", NAMESPACE, &mut arena)?
        .attribute("var", "", "nested")?
        .child(value)?
        .build()?;
    let text = field(
        FORM_TYPE,
        Some("text-single"),
        &["urn:example:another"],
        &mut arena,
    )?;
    for (case, children) in [
        ("untyped", &[untyped][..]),
        ("hidden", &[hidden]),
        ("after a malformed field", &[nested, hidden]),
        ("beside a typed FORM_TYPE field", &[text, hidden]),
    ] {
        assert_eq!(
            named_type("form", children, &mut arena)?,
            Ok(Some(FORM.to_owned())),
            "{case}"
        );
    }
    for values in [&[][..], &[FORM, FORM]] {
        let other = field(FORM_TYPE, Some("hidden"), values, &mut arena)?;
        assert_eq!(
            named_type("form", &[other], &mut arena)?,
            Err(FormError::Malformed),
            "{values:?}"
        );
    }
    Ok(())
}

#[test]
fn a_visible_form_type_counts_only_in_a_submitted_form() -> TestResult {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let visible = field(FORM_TYPE, Some("text-single"), &[FORM], &mut arena)?;
    for (kind, named) in [("form", None), ("result", None), ("submit", Some(FORM))] {
        assert_eq!(
            named_type(kind, &[visible], &mut arena)?,
            Ok(named.map(str::to_owned)),
            "{kind}"
        );
    }
    Ok(())
}

#[test]
fn the_first_of_several_form_types_decides_for_every_reader() -> TestResult {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let one = field("one", None, &["a"], &mut arena)?;
    let hidden = form_type_in(FORM, &mut arena)?;
    let visible = field(FORM_TYPE, Some("text-single"), &[FORM], &mut arena)?;
    let other = field(FORM_TYPE, None, &["urn:example:another"], &mut arena)?;
    let empty = field(FORM_TYPE, None, &[], &mut arena)?;
    for first in [hidden, visible] {
        for second in [hidden, visible, other, empty] {
            let children = [first, one, second];
            assert_eq!(
                named_type("submit", &children, &mut arena)?,
                Ok(Some(FORM.to_owned()))
            );
            assert_eq!(read(&children, &mut arena)?, Ok(fields(&[("one", &["a"])])));
        }
        let children = [other, one, first];
        assert_eq!(
            named_type("submit", &children, &mut arena)?,
            Ok(Some("urn:example:another".to_owned()))
        );
        assert_eq!(read(&children, &mut arena)?, Err(FormError::Malformed));
    }
    Ok(())
}

#[test]
fn value_with_markup_is_malformed() -> TestResult {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let markup = Element::builder_in("b", "urn:example:markup", &mut arena)?.build()?;
    let value = Element::builder_in("value", NAMESPACE, &mut arena)?
        .child(markup)?
        .build()?;
    let nested = Element::builder_in("field", NAMESPACE, &mut arena)?
        .attribute("var", "", "nested")?
        .child(value)?
        .build()?;
    assert_eq!(read(&[nested], &mut arena)?, Err(FormError::Malformed));
    Ok(())
}

#[test]
fn reading_stops_at_the_first_field_error() -> TestResult {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let first = field("first", None, &[], &mut arena)?;
    let second = field("second", None, &[], &mut arena)?;
    let form = Element::builder_in("x", NAMESPACE, &mut arena)?
        .child(first)?
        .child(second)?
        .build()?;
    let mut seen = Vec::new();
    let read = read_submit(&form.resolve(&arena)?, FORM, |var, _| {
        seen.push(var);
        Err(FormError::Malformed)
    });
    assert_eq!(read, Err(FormError::Malformed));
    assert_eq!(seen, ["first"]);
    Ok(())
}

#[test]
fn built_fields_carry_label_type_var_value_and_options() -> TestResult {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let options = [
        option_in("Anyone", "anyone", &mut arena)?,
        option_in("Nobody", "none", &mut arena)?,
    ];
    let list = field_in(
        "pm",
        Some(FieldType::ListSingle),
        "Who?",
        "anyone",
        &options,
        &mut arena,
    )?;
    assert_eq!(
        xml(list, &arena)?,
        "<field xmlns=\"jabber:x:data\" label=\"Who?\" type=\"list-single\" var=\"pm\">\
<value>anyone</value>\
<option label=\"Anyone\"><value>anyone</value></option>\
<option label=\"Nobody\"><value>none</value></option>\
</field>"
    );
    let untyped = field_in("count", None, "Count", "", &[], &mut arena)?;
    assert_eq!(
        xml(untyped, &arena)?,
        "<field xmlns=\"jabber:x:data\" label=\"Count\" var=\"count\"><value/></field>"
    );
    let form_type = form_type_in(FORM, &mut arena)?;
    assert_eq!(
        xml(form_type, &arena)?,
        "<field xmlns=\"jabber:x:data\" type=\"hidden\" var=\"FORM_TYPE\">\
<value>urn:example:form</value></field>"
    );
    Ok(())
}

#[test]
fn field_types_use_their_wire_names() {
    for (kind, name) in [
        (FieldType::Boolean, "boolean"),
        (FieldType::Fixed, "fixed"),
        (FieldType::Hidden, "hidden"),
        (FieldType::JidMulti, "jid-multi"),
        (FieldType::JidSingle, "jid-single"),
        (FieldType::ListMulti, "list-multi"),
        (FieldType::ListSingle, "list-single"),
        (FieldType::TextMulti, "text-multi"),
        (FieldType::TextPrivate, "text-private"),
        (FieldType::TextSingle, "text-single"),
    ] {
        assert_eq!(kind.as_str(), name);
    }
}
