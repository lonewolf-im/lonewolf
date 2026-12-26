// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::parser::{MAX_HEADER_DECLARATION_BYTES, MAX_HEADER_LANG_BYTES};

/// Writes every stanza of a stream whose header has `attributes`, or `None` for a stanza over a limit.
fn written(attributes: &str, stanzas: &str) -> TestResult<Vec<Option<String>>> {
    block_on(async {
        let input = format!(
            "{} {attributes}>{stanzas}{CLOSE}",
            OPEN.trim_end_matches('>')
        );
        let mut parser = XmppParser::new(input.as_bytes(), config(65_536)?, GlobalChunkAllocator)
            .refuse_excess_per_stanza();
        open(&mut parser).await?;
        let mut written = Vec::new();
        loop {
            match parser.next_event().await? {
                Some(StreamEvent::Stanza(parsed)) => {
                    let mut xml = String::new();
                    parsed
                        .value()
                        .resolve(parsed.arena())?
                        .write_xml(&mut xml)?;
                    written.push(Some(xml));
                }
                Some(StreamEvent::RejectedStanza(parsed)) => {
                    assert_eq!(parsed.value().reason(), StanzaRejection::PolicyViolation);
                    written.push(None);
                }
                Some(StreamEvent::StreamEnd) => return Ok(written),
                _ => return Err("expected a stanza".into()),
            }
        }
    })
}

#[test]
fn a_stanza_declares_only_the_header_prefixes_that_it_uses() -> TestResult {
    const A: &str = " xmlns:a=\"urn:a\"";
    const B: &str = " xmlns:b=\"urn:b\"";
    let cases = [
        (String::new(), "<x xmlns=\"urn:x\"/>"),
        (
            String::new(),
            "<body xmlns=\"jabber:client\">a aa:y a-a:y http://a.test :b</body>",
        ),
        (A.into(), "<a:y xmlns=\"jabber:client\"/>"),
        (A.into(), "<x xmlns=\"urn:x\"><y><a:z/></y></x>"),
        (A.into(), "<x xmlns=\"urn:x\" a:k=\"1\"/>"),
        (B.into(), "<x xmlns=\"urn:x\" kind=\"b:z\"/>"),
        (B.into(), "<x xmlns=\"urn:x\">b:z</x>"),
        (B.into(), "<x xmlns=\"urn:x\">b:z<y/></x>"),
        (
            format!("{A}{B}"),
            "<x xmlns=\"urn:x\" path=\"//a:y[@b:k]\"/>",
        ),
        (String::new(), "<x xmlns=\"urn:x\"/>"),
    ];
    let stanzas: String = cases
        .iter()
        .map(|(_, content)| format!("<message>{content}</message>"))
        .collect();
    let written = written("xmlns:a='urn:a' xmlns:b='urn:b'", &stanzas)?;
    assert_eq!(written.len(), cases.len());
    for (written, (declarations, content)) in written.into_iter().zip(cases) {
        let written = written.ok_or("refused")?;
        let content = content.replace(" xmlns=\"jabber:client\"", "");
        assert_eq!(
            written,
            format!("<message xmlns=\"jabber:client\"{declarations}>{content}</message>")
        );
    }
    Ok(())
}

#[test]
fn a_header_prefix_on_the_stanza_itself_is_declared() -> TestResult {
    assert_eq!(
        written("xmlns:a='urn:a'", "<message a:k='1'/>")?,
        [Some(
            "<message xmlns=\"jabber:client\" xmlns:a=\"urn:a\" a:k=\"1\"/>".into()
        )]
    );
    Ok(())
}

#[test]
fn every_use_of_a_header_prefix_shares_one_declaration() -> TestResult {
    let stanza = format!(
        "<message>{}</message>",
        "<a:x a:k='a:v'>a:t</a:x><y xmlns='urn:y'><a:z/></y>".repeat(100)
    );
    let written = written("xmlns:a='urn:a'", &stanza)?;
    let [Some(xml)] = written.as_slice() else {
        return Err("expected one stanza".into());
    };
    assert_eq!(xml.matches("urn:a").count(), 1, "{xml}");
    assert_eq!(xml.matches("<a:x").count(), 100, "{xml}");
    assert_eq!(xml.matches("<a:z").count(), 100, "{xml}");
    Ok(())
}

#[test]
fn a_nearer_declaration_hides_the_one_of_the_header() -> TestResult {
    let stanzas = "<message xmlns:a='urn:near'><a:x kind='a:v'/></message>\
        <message><x xmlns='urn:x' xmlns:a='urn:near'><a:y/></x><a:z/></message>\
        <message><a:z/><x xmlns='urn:x' xmlns:a='urn:near'><a:y/></x></message>";
    let expanded = |parsed: Parsed<Stanza, GlobalChunkAllocator>| -> TestResult<Vec<String>> {
        let mut names = Vec::new();
        for child in parsed.value().resolve(parsed.arena())?.children()? {
            let child = child?;
            names.push(format!("{{{}}}{}", child.namespace(), child.name()));
            for node in child.children()? {
                if let NodeRef::Element(node) = node? {
                    names.push(format!("{{{}}}{}", node.namespace(), node.name()));
                }
            }
        }
        Ok(names)
    };
    let expected = [
        vec!["{urn:near}x"],
        vec!["{urn:x}x", "{urn:near}y", "{urn:a}z"],
        vec!["{urn:a}z", "{urn:x}x", "{urn:near}y"],
    ];
    let written = written("xmlns:a='urn:a'", stanzas)?;
    assert_eq!(written.len(), expected.len());
    for (written, expected) in written.into_iter().zip(expected) {
        let written = written.ok_or("refused")?;
        let names = block_on(async {
            let input = format!("{OPEN}{written}");
            let mut parser = XmppParser::new(input.as_bytes(), config(4096)?, GlobalChunkAllocator);
            open(&mut parser).await?;
            expanded(stanza(&mut parser).await?)
        })?;
        assert_eq!(names, expected, "{written}");
    }
    Ok(())
}

#[test]
fn a_stanza_over_the_limit_on_header_declarations_is_refused_alone() -> TestResult {
    let declaration = |prefix: &str, bytes: usize| {
        let namespace = "u".repeat(bytes - format!(" xmlns:{prefix}=\"\"").len());
        format!(" xmlns:{prefix}='{namespace}'")
    };
    let header = [("a", 300), ("b", 212), ("c", 213)]
        .map(|(prefix, bytes)| declaration(prefix, bytes))
        .concat();
    assert_eq!(MAX_HEADER_DECLARATION_BYTES, 300 + 212);
    let cases = [
        ("<message/>", true),
        ("<message><a:x/><a:y/><b:x b:k='a:v'/></message>", true),
        ("<message><a:x/><c:x/></message>", false),
        ("<message><a:x/><c:x>t</c:x></message>", false),
        ("<message a:k='' c:k=''/>", false),
        ("<message><x xmlns='urn:x'>a:x c:x</x></message>", false),
        ("<message><b:x/><c:x/></message>", true),
        (
            "<message><x xmlns='urn:x' xmlns:c='urn:c'><c:x/></x><a:x/></message>",
            true,
        ),
    ];
    let written = written(&header, &cases.map(|(stanza, _)| stanza).concat())?;
    let accepted: Vec<_> = written.iter().map(Option::is_some).collect();
    assert_eq!(accepted, cases.map(|(_, accepted)| accepted));
    Ok(())
}

#[test]
fn the_limit_on_header_declarations_counts_the_bytes_that_are_written() -> TestResult {
    for (count, accepted) in [(100, true), (101, false)] {
        let header = format!("xmlns:a='{}'", "&amp;".repeat(count));
        let written = written(&header, "<message><a:x/></message>")?;
        assert_eq!(written[0].is_some(), accepted, "{count}");
    }
    Ok(())
}

#[test]
fn a_stanza_takes_over_the_header_language_up_to_its_limit() -> TestResult {
    let longest = "l".repeat(MAX_HEADER_LANG_BYTES);
    let longer = "l".repeat(MAX_HEADER_LANG_BYTES + 1);
    for (header, inherited) in [
        ("es", " xml:lang=\"es\"".to_owned()),
        (&longest, format!(" xml:lang=\"{longest}\"")),
        (&longer, String::new()),
    ] {
        assert_eq!(
            written(
                &format!("xml:lang='{header}'"),
                &format!("<message/><message xml:lang='{longer}'/><message xml:lang=''/>")
            )?,
            [
                format!("<message xmlns=\"jabber:client\"{inherited}/>"),
                format!("<message xmlns=\"jabber:client\" xml:lang=\"{longer}\"/>"),
                "<message xmlns=\"jabber:client\" xml:lang=\"\"/>".into(),
            ]
            .map(Some)
        );
    }
    Ok(())
}

#[test]
fn a_stanza_takes_over_only_the_header_space_values_that_xml_defines() -> TestResult {
    for (header, inherited) in [
        ("default", " xml:space=\"default\""),
        ("preserve", " xml:space=\"preserve\""),
        ("Preserve", ""),
        ("preserve ", ""),
        ("", ""),
    ] {
        assert_eq!(
            written(
                &format!("xml:space='{header}'"),
                "<message/><message xml:space='other'/>"
            )?,
            [
                format!("<message xmlns=\"jabber:client\"{inherited}/>"),
                "<message xmlns=\"jabber:client\" xml:space=\"other\"/>".into(),
            ]
            .map(Some)
        );
    }
    Ok(())
}
