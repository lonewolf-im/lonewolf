// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use lonewolf_xmpp::stanza::StanzaErrorCondition;

use super::access::{Kind, METADATA, Reply, query};
use super::refusals::naming;
use super::{Archive, ORCHARD, START, TestResult, field, filter, paging};
use crate::mam::tests::{Rig, retention};

const DAY: Duration = Duration::from_secs(86_400);

/// The time after [`START`] at which the second of three entries, one second apart, has just not expired.
fn at_the_limit(retention: Duration) -> SystemTime {
    UNIX_EPOCH + Duration::from_millis(START + 1_000) + retention
}

impl Archive {
    fn answered(&self, at: SystemTime, kind: Kind, payload: &str) -> TestResult<Reply> {
        self.own_at(at, kind, payload)?
            .map_err(|condition| format!("{payload}: {condition:?}").into())
    }
}

#[test]
fn a_query_returns_no_stored_entry_older_than_the_retention_time() -> TestResult {
    for (limits, days) in [
        (BTreeMap::new(), 30),
        (retention(2)?, 2),
        (retention(3_650)?, 3_650),
    ] {
        let archive = Archive {
            rig: Rig::with_limits(limits)?,
        };
        let ids = archive.fill(3)?;
        let limit = at_the_limit(days * DAY);
        let everything_before = filter(&field("end", &["2010-07-10T23:08:25Z"]));
        for (after, kept) in [
            (Duration::ZERO, &ids[1..]),
            (Duration::from_micros(999), &ids[1..]),
            (Duration::from_millis(1), &ids[2..]),
            (Duration::from_millis(1_001), &[]),
        ] {
            let at = limit + after;
            for content in [
                "",
                &filter(&field("with", &[ORCHARD])),
                &filter(&field("start", &["2010-07-10T00:00:00Z"])),
                &paging("<before/>"),
            ] {
                let (found, _) = archive.answered(at, Kind::Query, &query(content))?;
                assert_eq!(found, kept, "{days} {after:?} {content}");
            }
            let (found, fin) = archive.answered(at, Kind::Query, &query(&everything_before))?;
            assert!(found.is_empty(), "{days} {after:?}");
            assert!(fin.contains("complete=\"true\""), "{fin}");
        }
    }
    Ok(())
}

#[test]
fn the_id_of_an_expired_entry_that_is_still_stored_is_not_found() -> TestResult {
    let archive = Archive {
        rig: Rig::with_limits(retention(2)?)?,
    };
    let ids = archive.fill(3)?;
    let at = at_the_limit(2 * DAY);
    for content in naming(&ids[0], &ids[2]) {
        assert_eq!(
            archive.own_at(at, Kind::Query, &query(&content))?.err(),
            Some(StanzaErrorCondition::ItemNotFound),
            "{content}"
        );
    }
    for content in naming(&ids[1], &ids[2]) {
        archive.answered(at, Kind::Query, &query(&content))?;
    }
    Ok(())
}

#[test]
fn metadata_starts_with_the_oldest_entry_within_the_retention_time() -> TestResult {
    let archive = Archive {
        rig: Rig::with_limits(retention(2)?)?,
    };
    let ids = archive.fill(3)?;
    let at = at_the_limit(2 * DAY);
    let (_, metadata) = archive.answered(at, Kind::Get, METADATA)?;
    assert_eq!(
        metadata,
        format!(
            "<metadata xmlns=\"urn:xmpp:mam:2\"><start id=\"{}\" timestamp=\"2010-07-10T23:08:26.000Z\"/><end id=\"{}\" timestamp=\"2010-07-10T23:08:27.000Z\"/></metadata>",
            ids[1], ids[2]
        )
    );
    let (_, metadata) = archive.answered(at + 2 * DAY, Kind::Get, METADATA)?;
    assert_eq!(metadata, "<metadata xmlns=\"urn:xmpp:mam:2\"/>");
    Ok(())
}
