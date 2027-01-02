// SPDX-License-Identifier: Apache-2.0

use lonewolf_storage::archive::NewArchiveEntry;
use lonewolf_xmpp::stanza::StanzaErrorCondition;

use super::{
    Allowed, Archive, EVERYTHING, JULIET, ORCHARD, START, TestResult, chat, field, filter, paging,
};
use crate::archive::ArchiveId;
use crate::mam::tests::NURSE;
use crate::tests::from_stream;

/// A query for each place that can name an entry.
pub(super) fn naming(id: &str, known: &str) -> [String; 6] {
    [
        filter(&field("before-id", &[id])),
        filter(&field("after-id", &[id])),
        filter(&field("ids", &[id])),
        filter(&field("ids", &[known, id])),
        paging(&format!("<before>{id}</before>")),
        paging(&format!("<after>{id}</after>")),
    ]
}

#[test]
fn an_id_that_names_no_entry_is_not_found() -> TestResult {
    let archive = Archive::new()?;
    let ids = archive.fill(3)?;
    let stored: ArchiveId = ids[1].parse()?;
    let other_nonce = ArchiveId::new(stored.position(), stored.nonce() ^ 1);
    let between = ArchiveId::new(stored.position() + 1, stored.nonce());
    let after = ArchiveId::new(ArchiveId::last_position(START + 9_000), 1);
    for id in [
        other_nonce.to_string(),
        between.to_string(),
        after.to_string(),
        ids[1].to_uppercase(),
        format!(" {}", ids[1]),
        "28482-98726-73623".to_owned(),
        "x".repeat(4_000),
    ] {
        for content in naming(&id, &ids[0]) {
            assert_eq!(
                archive.refusal(&content)?,
                StanzaErrorCondition::ItemNotFound,
                "{content}"
            );
        }
    }
    Ok(())
}

#[test]
fn an_unknown_id_is_not_found_even_when_no_entry_can_match() -> TestResult {
    let archive = Archive::new()?;
    let ids = archive.fill(1)?;
    let missing = ArchiveId::new(1, 1).to_string();
    let no_time = field("end", &["1970-01-01T00:00:00Z"]);
    for content in [
        filter(&format!("{no_time}{}", field("ids", &[&missing]))),
        filter(&format!("{no_time}{}", field("after-id", &[&missing]))),
        filter(&field("before-id", &[&ids[0]])) + &paging(&format!("<after>{missing}</after>")),
        paging(&format!("<max>0</max><after>{missing}</after>")),
    ] {
        assert_eq!(
            archive.refusal(&content)?,
            StanzaErrorCondition::ItemNotFound,
            "{content}"
        );
    }
    Ok(())
}

#[test]
fn an_empty_field_for_an_id_names_no_entry() -> TestResult {
    let archive = Archive::new()?;
    archive.fill(1)?;
    for content in [
        filter(&field("before-id", &[""])),
        filter(&field("after-id", &[""])),
        filter(&field("ids", &[""])),
        paging("<after/>"),
    ] {
        assert_eq!(
            archive.refusal(&content)?,
            StanzaErrorCondition::ItemNotFound,
            "{content}"
        );
    }
    Ok(())
}

#[test]
fn an_id_below_the_oldest_position_is_not_found() -> TestResult {
    let archive = Archive::new()?;
    let ids = archive.fill(3)?;
    let oldest = ids[1].parse::<ArchiveId>()?.position();
    let allowed = Allowed {
        oldest,
        ..EVERYTHING
    };
    for content in naming(&ids[0], &ids[2]) {
        assert_eq!(
            archive.refusal_in(allowed, "", &content)?,
            StanzaErrorCondition::ItemNotFound,
            "{content}"
        );
    }
    for content in naming(&ids[1], &ids[2]) {
        assert!(archive.answer(allowed, "", &content)?.is_ok(), "{content}");
    }
    Ok(())
}

#[test]
fn an_id_from_the_archive_of_another_account_is_not_found() -> TestResult {
    let archive = Archive::new()?;
    let ids = archive.fill(1)?;
    let message = from_stream(
        "jabber:client",
        &chat("nurse@capulet.example/hall", JULIET, "Hi"),
    );
    let mut others = Vec::new();
    for (owner, entry) in archive.rig.prepare(&message)? {
        let received_at = (START + 1_000) * 1_000;
        let stored = archive.append(vec![NewArchiveEntry {
            received_at,
            ..entry
        }])?;
        if owner.as_str() == NURSE {
            others.extend(stored);
        }
    }
    assert_eq!(others.len(), 1);
    for content in naming(&others[0].to_string(), &ids[0]) {
        assert_eq!(
            archive.refusal(&content)?,
            StanzaErrorCondition::ItemNotFound,
            "{content}"
        );
    }
    Ok(())
}

#[test]
fn an_unsupported_part_of_a_query_is_not_implemented() -> TestResult {
    let archive = Archive::new()?;
    archive.fill(1)?;
    for (attributes, content) in [
        ("", filter(&field("{urn:example}stanza-id", &["1"]))),
        ("", filter(&field("With", &[ORCHARD]))),
        ("", paging("<index>0</index>")),
        (" node='urn:example'", String::new()),
        (" node=''", String::new()),
    ] {
        assert_eq!(
            archive.refusal_in(EVERYTHING, attributes, &content)?,
            StanzaErrorCondition::FeatureNotImplemented,
            "{attributes} {content}"
        );
    }
    Ok(())
}

#[test]
fn a_malformed_query_is_a_bad_request() -> TestResult {
    let archive = Archive::new()?;
    archive.fill(1)?;
    let form =
        |kind: &str, form_type: &str| format!("<x xmlns='jabber:x:data'{kind}>{form_type}</x>");
    let mam = field("FORM_TYPE", &["urn:xmpp:mam:2"]);
    let submit = " type='submit'";
    for content in [
        form(submit, &field("FORM_TYPE", &["urn:xmpp:mam:1"])),
        form(submit, ""),
        form(submit, &field("FORM_TYPE", &[])),
        form("", &mam),
        form(" type='form'", &mam),
        form(" type='cancel'", &mam),
        form(submit, &mam).repeat(2),
        paging("").repeat(2),
        paging("<max>many</max>"),
        filter(&field("start", &["yesterday"])),
        filter(&field("end", &["2010-07-10"])),
        filter(&field("start", &[""])),
        filter(&field("with", &["@montague.example"])),
        filter(&field("with", &[""])),
        filter(&field("with", &["romeo@montague.example/"])),
        filter(&field("include-groupchat", &["maybe"])),
        filter(&field("with", &[ORCHARD]).repeat(2)),
        filter("<field var='start'><value><b xmlns='urn:x'/></value></field>"),
    ] {
        assert_eq!(
            archive.refusal(&content)?,
            StanzaErrorCondition::BadRequest,
            "{content}"
        );
    }
    for var in [
        "with",
        "start",
        "end",
        "before-id",
        "after-id",
        "include-groupchat",
    ] {
        for values in [&[][..], &["1", "1"]] {
            assert_eq!(
                archive.refusal(&filter(&field(var, values)))?,
                StanzaErrorCondition::BadRequest,
                "{var} {values:?}"
            );
        }
    }
    assert_eq!(
        archive.refusal(&filter(&field("ids", &[])))?,
        StanzaErrorCondition::BadRequest
    );
    Ok(())
}

#[test]
fn a_query_over_a_limit_violates_the_policy() -> TestResult {
    let archive = Archive::new()?;
    let ids = archive.fill(1)?;
    let values = vec![ids[0].as_str(); 101];
    assert_eq!(
        archive.refusal(&filter(&field("ids", &values)))?,
        StanzaErrorCondition::PolicyViolation
    );
    let query_id = |bytes: usize| format!(" queryid='{}'", "q".repeat(bytes));
    assert_eq!(
        archive.refusal_in(EVERYTHING, &query_id(1_025), "")?,
        StanzaErrorCondition::PolicyViolation
    );
    assert!(archive.answer(EVERYTHING, &query_id(1_024), "")?.is_ok());
    Ok(())
}

#[test]
fn a_scope_can_refuse_the_with_field_and_not_know_include_groupchat() -> TestResult {
    let archive = Archive::new()?;
    archive.fill(1)?;
    let allowed = Allowed {
        with: false,
        groupchat_field: false,
        ..EVERYTHING
    };
    for (fields, condition) in [
        (field("with", &[ORCHARD]), StanzaErrorCondition::Forbidden),
        (
            field("include-groupchat", &["true"]),
            StanzaErrorCondition::FeatureNotImplemented,
        ),
    ] {
        assert_eq!(
            archive.refusal_in(allowed, "", &filter(&fields))?,
            condition
        );
    }
    let plain = filter(&field("start", &["2010-07-10T00:00:00Z"]));
    assert!(archive.answer(allowed, "", &plain)?.is_ok());
    Ok(())
}
