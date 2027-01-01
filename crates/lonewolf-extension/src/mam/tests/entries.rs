// SPDX-License-Identifier: Apache-2.0

use lonewolf_storage::archive::ARCHIVE_ENTRY_OVERHEAD_BYTES;
use lonewolf_xmpp::stanza::MessageType;

use super::{JULIET, NURSE, Rig, TestResult, byte_limit, children, meta};
use crate::archive::ArchiveDirection;
use crate::mam::entry::AccountMeta;
use crate::tests::{declarations, from_stream};

const BODY: &str = r#"<body xmlns="jabber:client">Anon</body>"#;

#[test]
fn a_chat_message_gets_one_entry_in_the_archive_of_each_account() -> TestResult {
    let rig = Rig::new()?;
    rig.send(
            "<message from='juliet@capulet.example/balcony' to='nurse@capulet.example/hall' type='chat' id='m1' xml:lang='it'><body>Anon</body><body xml:lang='en'>Soon</body><thread>t1</thread></message>",
        )?;
    for (owner, peer, direction) in [
        (JULIET, NURSE, ArchiveDirection::Sent),
        (NURSE, JULIET, ArchiveDirection::Received),
    ] {
        let entries = rig.entries(owner)?;
        assert_eq!(entries.len(), 1, "{owner}");
        assert_eq!(&*entries[0].peer, peer);
        assert_eq!(
            meta(&entries[0])?,
            AccountMeta {
                direction,
                kind: MessageType::Chat,
                from: "juliet@capulet.example/balcony",
                to: "nurse@capulet.example/hall",
                id: Some("m1"),
                lang: Some("it"),
            }
        );
        assert_eq!(
            children(&entries[0])?,
            [
                BODY,
                r#"<body xmlns="jabber:client" xml:lang="en">Soon</body>"#,
                r#"<thread xmlns="jabber:client">t1</thread>"#,
            ]
        );
    }
    Ok(())
}

#[test]
fn a_message_from_another_server_is_stored_for_its_recipient() -> TestResult {
    let rig = Rig::new()?;
    rig.route(&from_stream(
            "jabber:server",
            "<message from='romeo@montague.example/orchard' to='juliet@capulet.example'><body>Anon</body></message>",
        ))?;
    let entries = rig.entries(JULIET)?;
    assert_eq!(entries.len(), 1);
    assert_eq!(&*entries[0].peer, "romeo@montague.example");
    assert_eq!(
        meta(&entries[0])?,
        AccountMeta {
            direction: ArchiveDirection::Received,
            kind: MessageType::Normal,
            from: "romeo@montague.example/orchard",
            to: JULIET,
            id: None,
            lang: None,
        }
    );
    assert_eq!(children(&entries[0])?, [BODY]);
    Ok(())
}

#[test]
fn a_private_message_to_an_occupant_has_the_room_as_peer() -> TestResult {
    let rig = Rig::new()?;
    rig.send(
            "<message from='juliet@capulet.example/balcony' to='ball@rooms.example/Romeo' type='chat'><body>Anon</body><x xmlns='http://jabber.org/protocol/muc#user'/></message>",
        )?;
    let entries = rig.entries(JULIET)?;
    assert_eq!(entries.len(), 1);
    assert_eq!(&*entries[0].peer, "ball@rooms.example");
    assert_eq!(meta(&entries[0])?.to, "ball@rooms.example/Romeo");
    Ok(())
}

#[test]
fn a_message_to_oneself_has_one_entry_and_the_own_address_as_peer() -> TestResult {
    let rig = Rig::new()?;
    rig.send(
            "<message from='juliet@capulet.example/balcony' to='juliet@capulet.example' type='chat'><body>Anon</body></message>",
        )?;
    let entries = rig.entries(JULIET)?;
    assert_eq!(entries.len(), 1);
    assert_eq!(&*entries[0].peer, JULIET);
    assert_eq!(meta(&entries[0])?.direction, ArchiveDirection::Sent);
    Ok(())
}

#[test]
fn an_entry_has_every_child_of_the_message() -> TestResult {
    let id = |by: &str| format!(r#"<stanza-id xmlns="urn:xmpp:sid:0" id="i" by="{by}"/>"#);
    let sent = [
        r#"<origin-id xmlns="urn:xmpp:sid:0" id="o"/>"#.to_owned(),
        id("ball@rooms.example"),
        BODY.to_owned(),
        id("juliet@capulet.example/balcony"),
        r#"<stanza-id xmlns="urn:example:sid" by="juliet@capulet.example"/>"#.to_owned(),
        r#"<stanza-id xmlns="urn:xmpp:sid:0" id="i"/>"#.to_owned(),
    ]
    .concat();
    let rig = Rig::new()?;
    rig.send(&format!(
            "<message from='juliet@capulet.example/balcony' to='nurse@capulet.example' type='chat'>{sent}</message>"
        ))?;
    for owner in [JULIET, NURSE] {
        let entries = rig.entries(owner)?;
        assert_eq!(children(&entries[0])?.concat(), sent, "{owner}");
    }
    Ok(())
}

#[test]
fn a_full_archive_drops_its_oldest_entry() -> TestResult {
    let rig = Rig::with_limits(byte_limit(1_048_576)?)?;
    let body = "x".repeat(400_000);
    for id in 1..=3 {
        rig.send(&format!(
                "<message from='juliet@capulet.example/balcony' to='romeo@montague.example' type='chat' id='{id}'><body>{body}</body></message>"
            ))?;
    }
    let entries = rig.entries(JULIET)?;
    let ids = entries
        .iter()
        .map(|entry| Ok(meta(entry)?.id))
        .collect::<TestResult<Vec<_>>>()?;
    assert_eq!(ids, [Some("2"), Some("3")]);
    assert_eq!(
        rig.samples()?,
        [
            r#"mam_messages_total{outcome="stored"} 3"#,
            r#"mam_removed_entries_total{reason="quota"} 1"#,
        ]
    );
    Ok(())
}

#[test]
fn a_host_without_a_limit_has_the_default_one() -> TestResult {
    let rig = Rig::new()?;
    let body = "x".repeat(1_000_000);
    for _ in 0..17 {
        rig.send(&format!(
                "<message from='juliet@capulet.example/balcony' to='romeo@montague.example' type='chat'><body>{body}</body></message>"
            ))?;
    }
    assert_eq!(rig.entries(JULIET)?.len(), 16);
    Ok(())
}

fn to_romeo(attributes: &str, children: &str) -> String {
    format!(
        "<message from='juliet@capulet.example/balcony' to='romeo@montague.example' type='chat'{attributes}><body/>{children}</message>"
    )
}

#[test]
fn a_message_that_no_entry_can_hold_is_not_kept() -> TestResult {
    let long_namespace = format!(" xmlns:p='urn:{}'", "n".repeat(8_192));
    let attributes = (0..256)
        .map(|index| format!(" a{index}='v'"))
        .collect::<String>();
    for (name, declared, children) in [
        ("size", "", format!("<a>{}</a>", "x".repeat(1_048_576))),
        (
            "repeated declarations",
            long_namespace.as_str(),
            "<p:a/>".repeat(200),
        ),
        (
            "attributes",
            " xmlns:p='urn:p'",
            format!("<p:a{attributes}/>"),
        ),
        ("elements", "", "<a/>".repeat(35_000)),
        ("space", "", "<a xml:space='wide'/>".into()),
        (
            "metadata",
            &format!(" id='{}'", "i".repeat(8_192)),
            String::new(),
        ),
    ] {
        let rig = Rig::new()?;
        rig.send(&to_romeo(declared, &children))
            .map_err(|error| format!("{name}: {error}"))?;
        assert!(rig.entries(JULIET)?.is_empty(), "{name}");
        assert_eq!(
            rig.samples()?,
            [r#"mam_messages_total{outcome="not_kept"} 1"#],
            "{name}"
        );
    }
    Ok(())
}

#[test]
fn a_message_that_fills_what_a_client_may_send_is_stored() -> TestResult {
    let prefixed = "<p0:a/><p53:a/>";
    for (name, declared, sent, kept) in [
        (
            "depth",
            "",
            format!("{}{}", "<a>".repeat(126), "</a>".repeat(126)),
            1,
        ),
        ("declarations", &*declarations(54), prefixed.into(), 2),
        (
            "stream namespace",
            "",
            "<stream:a/><b xmlns='http://etherx.jabber.org/streams'/>".into(),
            2,
        ),
    ] {
        let rig = Rig::new()?;
        rig.send(&to_romeo(declared, &sent))
            .map_err(|error| format!("{name}: {error}"))?;
        let entries = rig.entries(JULIET)?;
        assert_eq!(entries.len(), 1, "{name}");
        assert_eq!(children(&entries[0])?.len(), 1 + kept, "{name}");
    }
    Ok(())
}

#[test]
fn a_document_far_longer_than_its_message_is_not_kept() -> TestResult {
    let long = format!(" xmlns:p='urn:{}'", "n".repeat(2_500));
    let usual = (0..6)
        .map(|index| format!(" xmlns:n{index}='urn:xmpp:some:extension:{index}'"))
        .collect::<String>();
    let used = (0..6).map(|index| format!("<n{index}:a/>")).collect();
    for (declared, children, kept) in [
        (&long, "<p:a/>".repeat(2), 1),
        (&long, "<p:a/>".repeat(3), 0),
        (&long, "<p:a/>".repeat(410), 0),
        (&usual, used, 1),
        (&String::new(), "<a b=''/>".repeat(1_000), 0),
        (&String::new(), "<a xmlns='u' b=''/>".repeat(1_000), 1),
    ] {
        let rig = Rig::new()?;
        rig.send(&to_romeo(declared, &children))?;
        assert_eq!(rig.entries(JULIET)?.len(), kept, "{}", children.len());
        let outcome = ["not_kept", "stored"][kept];
        let sample = format!("mam_messages_total{{outcome=\"{outcome}\"}} 1");
        assert_eq!(rig.samples()?, [sample]);
    }
    Ok(())
}

#[test]
fn an_entry_counts_at_most_three_times_its_message_and_9_kib() -> TestResult {
    let long = "l".repeat(1_023);
    let namespace = "n".repeat(2_500);
    let message = |children| {
        format!(
            "<message from='juliet@capulet.example/balcony' to='{long}@montague.example/{long}' type='chat' id='{}' xmlns:p='urn:{namespace}'><body/>{}</message>",
            "i".repeat(5_900),
            "<p:a/>".repeat(children)
        )
    };
    let rig = Rig::new()?;
    for children in 1..20 {
        rig.send(&message(children))?;
    }
    let entries = rig.entries(JULIET)?;
    let largest = entries.last().ok_or("no entry")?;
    let length = message(entries.len()).len();
    let counted = ARCHIVE_ENTRY_OVERHEAD_BYTES as usize
        + 2 * largest.peer.len()
        + largest.meta.len()
        + largest.payload.len();
    assert!(counted > 2 * length + 4_096, "{counted} {length}");
    assert!(counted <= 3 * length + 9_216, "{counted} {length}");
    Ok(())
}

#[test]
fn a_record_with_unknown_trailing_bytes_decodes() {
    let meta = AccountMeta {
        direction: ArchiveDirection::Received,
        kind: MessageType::Normal,
        from: "romeo@montague.example/orchard",
        to: JULIET,
        id: None,
        lang: Some(""),
    };
    let record = meta.encode();
    assert_eq!(record.capacity(), record.len());
    assert_eq!(AccountMeta::decode(&record), Some(meta));
    for trailing in [&[200, 0, 2, 7, 7][..], &[200], &[200, 1, 0, 7], &[0; 9]] {
        let mut later = record.clone();
        later.extend_from_slice(trailing);
        assert_eq!(AccountMeta::decode(&later), Some(meta), "{trailing:?}");
    }
    let required = record.len() - 3;
    for cut in 0..required {
        assert_eq!(AccountMeta::decode(&record[..cut]), None, "{cut}");
    }
}
