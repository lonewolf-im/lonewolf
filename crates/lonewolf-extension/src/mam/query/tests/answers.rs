// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeSet;

use lonewolf_util::arena::{Arena, ArenaConfig, ArenaRead, GlobalChunkAllocator};
use lonewolf_xmpp::stanza::{CLIENT_NAMESPACE, ElementRef, NodeRef};

use super::{
    Archive, BALCONY, EVERYTHING, JULIET, ORCHARD, START, TestResult, chat, element, field, filter,
    paging, texts,
};
use crate::archive::ArchiveId;
use crate::mam::query::form;

#[test]
fn a_result_names_the_entry_and_the_query_and_forwards_the_message() -> TestResult {
    let archive = Archive::new()?;
    let message = "<message from='romeo@montague.example/orchard' to='juliet@capulet.example' type='chat' id='m&amp;1' xml:lang='it'><body>Ciao</body><body xml:lang='en'>Hi</body><r:request xmlns:r='urn:xmpp:receipts'/></message>";
    let ids = texts(&archive.store([((START + 7) * 1_000, message.to_owned())])?);
    let page = archive
        .answer(EVERYTHING, " queryid='f&amp;27'", "")?
        .map_err(|error| format!("{error:?}"))?;
    let id = &ids[0];
    assert_eq!(
        page.results,
        [format!(
            "<message xmlns=\"jabber:client\" from=\"{JULIET}\" to=\"{BALCONY}\"><result xmlns=\"urn:xmpp:mam:2\" id=\"{id}\" queryid=\"f&amp;27\"><forwarded xmlns=\"urn:xmpp:forward:0\"><delay xmlns=\"urn:xmpp:delay\" stamp=\"2010-07-10T23:08:25.007Z\"/><message xmlns=\"jabber:client\" from=\"{ORCHARD}\" to=\"{JULIET}\" id=\"m&amp;1\" type=\"chat\" xml:lang=\"it\"><body xmlns=\"jabber:client\">Ciao</body><body xmlns=\"jabber:client\" xml:lang=\"en\">Hi</body><r:request xmlns=\"jabber:client\" xmlns:r=\"urn:xmpp:receipts\"/></message></forwarded></result></message>"
        )]
    );
    assert_eq!(
        page.fin,
        format!(
            "<fin xmlns=\"urn:xmpp:mam:2\" complete=\"true\"><set xmlns=\"http://jabber.org/protocol/rsm\"><first>{id}</first><last>{id}</last></set></fin>"
        )
    );
    Ok(())
}

fn attributes<R: ArenaRead>(element: &ElementRef<'_, R>) -> TestResult<BTreeSet<[String; 3]>> {
    element
        .attributes()?
        .map(|attribute| {
            let attribute = attribute?;
            Ok([attribute.namespace, attribute.name, attribute.value].map(Into::into))
        })
        .collect()
}

fn children<R: ArenaRead>(element: &ElementRef<'_, R>) -> TestResult<Vec<String>> {
    element
        .children()?
        .map(|node| {
            let NodeRef::Element(child) = node? else {
                return Err("text between the children".into());
            };
            let mut xml = String::new();
            child.write_xml(&mut xml)?;
            Ok(xml)
        })
        .collect()
}

#[test]
fn a_forwarded_message_equals_the_archived_one() -> TestResult {
    let archive = Archive::new()?;
    let messages = [
        "<message from='juliet@capulet.example/balcony' to='romeo@montague.example'><body>Normal</body></message>",
        "<message from='romeo@montague.example/orchard' to='juliet@capulet.example/balcony' type='chat' id='m2'><body>One &lt;two&gt; &amp; three</body><thread parent='t0'>t1</thread></message>",
        "<message from='romeo@montague.example/orchard' to='juliet@capulet.example' type='chat' xml:lang='fr'><subject>Sujet</subject><body>Corps</body></message>",
        "<message from='romeo@montague.example/orchard' to='juliet@capulet.example' type='chat'><encrypted xmlns='eu.siacs.conversations.axolotl'><header sid='1'><key rid='2'>AA==</key></header><payload>BB==</payload></encrypted><store xmlns='urn:xmpp:hints'/></message>",
        "<message from='romeo@montague.example/orchard' to='juliet@capulet.example' type='chat'><body>Kept</body><stanza-id xmlns='urn:xmpp:sid:0' by='montague.example' id='theirs'/></message>",
    ];
    let stored = messages
        .iter()
        .zip(0..)
        .map(|(message, index)| ((START + index) * 1_000, (*message).to_owned()));
    archive.store(stored)?;
    let page = archive.page("")?;
    assert_eq!(page.results.len(), messages.len());
    for (result, message) in page.results.iter().zip(messages) {
        let message = message.replacen("<message ", "<message xmlns='jabber:client' ", 1);
        let pair = element(&format!("<pair xmlns='urn:test'>{result}{message}</pair>"))?;
        let pair = pair.value().resolve(pair.arena())?;
        let messages = pair
            .children()?
            .map(|node| match node? {
                NodeRef::Element(message) => Ok(message),
                NodeRef::Text(_) => Err("text between the messages".into()),
            })
            .collect::<TestResult<Vec<_>>>()?;
        let [result, sent] = &messages[..] else {
            return Err("not two messages".into());
        };
        let forwarded = result
            .child("result", "urn:xmpp:mam:2")?
            .ok_or("no result")?
            .child("forwarded", "urn:xmpp:forward:0")?
            .ok_or("no forwarded stanza")?
            .child("message", CLIENT_NAMESPACE)?
            .ok_or("no message")?;
        assert_eq!(attributes(&forwarded)?, attributes(sent)?);
        assert_eq!(children(&forwarded)?, children(sent)?);
    }
    Ok(())
}

#[test]
fn a_query_without_a_match_has_an_empty_set_and_is_complete() -> TestResult {
    let archive = Archive::new()?;
    let empty = "<fin xmlns=\"urn:xmpp:mam:2\" complete=\"true\"><set xmlns=\"http://jabber.org/protocol/rsm\"/></fin>";
    let nobody = filter(&field("with", &["tybalt@capulet.example"]));
    for stored in [0, 3] {
        archive.fill(stored)?;
        for position in ["", "<before/>"] {
            let page = archive.page(&format!("{nobody}{}", paging(position)))?;
            assert!(page.results.is_empty());
            assert_eq!(page.fin, empty);
        }
    }
    Ok(())
}

#[test]
fn the_end_of_a_page_has_no_count_index_or_stability() -> TestResult {
    let archive = Archive::new()?;
    let ids = archive.fill(3)?;
    let page = archive.page(&paging("<max>2</max>"))?;
    assert_eq!(
        page.fin,
        format!(
            "<fin xmlns=\"urn:xmpp:mam:2\"><set xmlns=\"http://jabber.org/protocol/rsm\"><first>{}</first><last>{}</last></set></fin>",
            ids[0], ids[1]
        )
    );
    Ok(())
}

#[test]
fn metadata_names_the_oldest_and_the_newest_entry() -> TestResult {
    let archive = Archive::new()?;
    let empty = "<metadata xmlns=\"urn:xmpp:mam:2\"/>";
    assert_eq!(archive.metadata(0)?, empty);
    let times = [0, 500, 1_432].map(|after| (START + after) * 1_000);
    let ids = archive.store(times.map(|at| (at, chat(ORCHARD, JULIET, "Hi"))))?;
    let between = |first: (ArchiveId, &str), last: (ArchiveId, &str)| {
        format!(
            "<metadata xmlns=\"urn:xmpp:mam:2\"><start id=\"{}\" timestamp=\"{}\"/><end id=\"{}\" timestamp=\"{}\"/></metadata>",
            first.0, first.1, last.0, last.1
        )
    };
    let last = (ids[2], "2010-07-10T23:08:26.432Z");
    for (oldest, first) in [
        (0, (ids[0], "2010-07-10T23:08:25.000Z")),
        (ids[1].position(), (ids[1], "2010-07-10T23:08:25.500Z")),
        (ids[2].position(), last),
    ] {
        assert_eq!(archive.metadata(oldest)?, between(first, last));
    }
    assert_eq!(archive.metadata(ids[2].position() + 1)?, empty);
    Ok(())
}

#[test]
fn the_form_lists_the_supported_fields_and_requires_none() -> TestResult {
    let fields = "<field type=\"hidden\" var=\"FORM_TYPE\"><value>urn:xmpp:mam:2</value></field><field type=\"jid-single\" var=\"with\"/><field type=\"text-single\" var=\"start\"/><field type=\"text-single\" var=\"end\"/><field type=\"text-single\" var=\"before-id\"/><field type=\"text-single\" var=\"after-id\"/><field type=\"list-multi\" var=\"ids\"><validate xmlns=\"http://jabber.org/protocol/xdata-validate\" datatype=\"xs:string\"><open/></validate></field>";
    let groupchat = "<field type=\"boolean\" var=\"include-groupchat\"/>";
    for (groupchat_field, last) in [(true, groupchat), (false, "")] {
        let mut arena = Arena::<GlobalChunkAllocator>::try_new(ArenaConfig::default())?;
        let mut xml = String::new();
        form(groupchat_field, &mut arena)?
            .resolve(&arena)?
            .write_xml(&mut xml)?;
        assert_eq!(
            xml,
            format!(
                "<query xmlns=\"urn:xmpp:mam:2\"><x xmlns=\"jabber:x:data\" type=\"form\">{fields}{last}</x></query>"
            )
        );
    }
    Ok(())
}
