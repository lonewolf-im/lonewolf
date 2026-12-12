// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroUsize;

use futures_executor::block_on;

use super::TestResult;
use crate::muc::{
    MAX_MUC_AFFILIATION_BYTES, MAX_MUC_ROOM_BYTES, MucRoomError, MucRoomReads, MucRoomWrites,
    StoredMucAffiliation, StoredMucRoom,
};
use crate::{Storage, WriteTransaction};

const SERVICE: &str = "conference.example.com";

fn room(name: &str, record: &[u8]) -> StoredMucRoom {
    StoredMucRoom {
        room: Box::from(name),
        record: Box::from(record),
    }
}

async fn rooms(reader: &impl MucRoomReads, service: &str) -> TestResult<Vec<StoredMucRoom>> {
    rooms_after(reader, service, None).await
}

async fn rooms_after(
    reader: &impl MucRoomReads,
    service: &str,
    after: Option<&str>,
) -> TestResult<Vec<StoredMucRoom>> {
    Ok(reader
        .muc_rooms_after(service, after, NonZeroUsize::MAX)
        .await?)
}

pub(crate) fn muc_rooms_round_trip_and_replace_the_whole_record<S: Storage>(
    storage: S,
) -> TestResult {
    block_on(async {
        let mut writer = storage.begin_write().await?;
        assert!(rooms(&writer, SERVICE).await?.is_empty());
        writer
            .put_muc_room(SERVICE, "coven", b"owner=alice;subject=old")
            .await?;
        writer.put_muc_room(SERVICE, "empty", b"").await?;
        assert_eq!(
            rooms(&writer, SERVICE).await?,
            [
                room("coven", b"owner=alice;subject=old"),
                room("empty", b"")
            ]
        );
        writer.commit().await?;

        let mut writer = storage.begin_write().await?;
        writer.put_muc_room(SERVICE, "coven", b"new").await?;
        writer.commit().await?;
        assert_eq!(
            rooms(&storage.begin_read().await?, SERVICE).await?,
            [room("coven", b"new"), room("empty", b"")]
        );
        Ok(())
    })
}

pub(crate) fn muc_rooms_after_returns_rooms_in_key_order_and_resumes_after_the_cursor<
    S: Storage,
>(
    storage: S,
) -> TestResult {
    block_on(async {
        let mut writer = storage.begin_write().await?;
        for name in ["witches", "coven", "abbey", "moon"] {
            writer.put_muc_room(SERVICE, name, name.as_bytes()).await?;
        }
        writer.commit().await?;

        let reader = storage.begin_read().await?;
        assert_eq!(
            rooms(&reader, SERVICE).await?,
            [
                room("abbey", b"abbey"),
                room("coven", b"coven"),
                room("moon", b"moon"),
                room("witches", b"witches"),
            ]
        );
        assert_eq!(
            rooms_after(&reader, SERVICE, Some("coven")).await?,
            [room("moon", b"moon"), room("witches", b"witches")]
        );
        assert_eq!(
            rooms_after(&reader, SERVICE, Some("covens")).await?,
            [room("moon", b"moon"), room("witches", b"witches")]
        );
        assert_eq!(
            rooms_after(&reader, SERVICE, Some("")).await?,
            [
                room("abbey", b"abbey"),
                room("coven", b"coven"),
                room("moon", b"moon"),
                room("witches", b"witches"),
            ]
        );
        assert!(
            rooms_after(&reader, SERVICE, Some("witches"))
                .await?
                .is_empty()
        );
        assert!(rooms_after(&reader, SERVICE, Some("zzz")).await?.is_empty());
        Ok(())
    })
}

pub(crate) fn muc_rooms_after_returns_at_most_limit_rooms<S: Storage>(storage: S) -> TestResult {
    block_on(async {
        let mut writer = storage.begin_write().await?;
        for name in ["abbey", "coven", "moon"] {
            writer.put_muc_room(SERVICE, name, name.as_bytes()).await?;
        }
        writer.commit().await?;

        let reader = storage.begin_read().await?;
        let two = NonZeroUsize::new(2).ok_or("zero limit")?;
        assert_eq!(
            reader.muc_rooms_after(SERVICE, None, two).await?,
            [room("abbey", b"abbey"), room("coven", b"coven")]
        );
        assert_eq!(
            reader.muc_rooms_after(SERVICE, Some("coven"), two).await?,
            [room("moon", b"moon")]
        );
        assert_eq!(
            reader
                .muc_rooms_after(SERVICE, Some("abbey"), NonZeroUsize::MIN)
                .await?,
            [room("coven", b"coven")]
        );
        Ok(())
    })
}

pub(crate) fn muc_rooms_are_isolated_by_service_including_prefix_names<S: Storage>(
    storage: S,
) -> TestResult {
    block_on(async {
        let services = ["conference", "conference.a", "conference.ab"];
        let mut writer = storage.begin_write().await?;
        for service in services {
            for name in ["", "coven", "zzz"] {
                let record = format!("{service}/{name}");
                writer
                    .put_muc_room(service, name, record.as_bytes())
                    .await?;
            }
        }
        writer.commit().await?;

        let reader = storage.begin_read().await?;
        for service in services {
            let expected =
                ["", "coven", "zzz"].map(|name| room(name, format!("{service}/{name}").as_bytes()));
            assert_eq!(rooms(&reader, service).await?, expected);
            assert!(rooms_after(&reader, service, Some("zzz")).await?.is_empty());
        }
        assert!(rooms(&reader, "conference.").await?.is_empty());
        assert!(rooms(&reader, "conference.a\0").await?.is_empty());

        let mut writer = storage.begin_write().await?;
        assert!(writer.delete_muc_room("conference.a", "coven").await?);
        assert!(!writer.delete_muc_room("conference.a", "coven").await?);
        writer.commit().await?;
        let reader = storage.begin_read().await?;
        assert_eq!(
            rooms(&reader, "conference.a").await?,
            [room("", b"conference.a/"), room("zzz", b"conference.a/zzz")]
        );
        for service in ["conference", "conference.ab"] {
            assert_eq!(rooms(&reader, service).await?.len(), 3);
        }
        Ok(())
    })
}

pub(crate) fn muc_room_over_the_byte_limit_is_refused_and_writes_nothing<S: Storage>(
    storage: S,
) -> TestResult {
    block_on(async {
        let largest = vec![b'a'; MAX_MUC_ROOM_BYTES];
        let oversized = vec![b'b'; MAX_MUC_ROOM_BYTES + 1];
        let mut writer = storage.begin_write().await?;
        writer.put_muc_room(SERVICE, "coven", &largest).await?;
        for name in ["coven", "witches"] {
            let error = writer
                .put_muc_room(SERVICE, name, &oversized)
                .await
                .expect_err("oversized record accepted");
            assert!(matches!(error, MucRoomError::TooLarge));
        }
        assert_eq!(rooms(&writer, SERVICE).await?, [room("coven", &largest)]);
        writer.commit().await?;
        assert_eq!(
            rooms(&storage.begin_read().await?, SERVICE).await?,
            [room("coven", &largest)]
        );
        Ok(())
    })
}

pub(crate) fn deleting_a_muc_room_reports_existence_and_repeated_deletion_succeeds<S: Storage>(
    storage: S,
) -> TestResult {
    block_on(async {
        let mut writer = storage.begin_write().await?;
        writer.put_muc_room(SERVICE, "coven", b"coven").await?;
        writer.put_muc_room(SERVICE, "witches", b"witches").await?;
        writer.commit().await?;

        let mut writer = storage.begin_write().await?;
        assert!(writer.delete_muc_room(SERVICE, "coven").await?);
        assert!(!writer.delete_muc_room(SERVICE, "coven").await?);
        assert!(!writer.delete_muc_room(SERVICE, "absent").await?);
        assert!(
            !writer
                .delete_muc_room("conference.example.org", "witches")
                .await?
        );
        writer.commit().await?;

        let mut writer = storage.begin_write().await?;
        assert!(!writer.delete_muc_room(SERVICE, "coven").await?);
        writer.commit().await?;
        assert_eq!(
            rooms(&storage.begin_read().await?, SERVICE).await?,
            [room("witches", b"witches")]
        );
        Ok(())
    })
}

pub(crate) fn muc_room_writes_are_atomic_with_the_transaction<S: Storage>(
    storage: S,
) -> TestResult {
    block_on(async {
        let mut writer = storage.begin_write().await?;
        writer.put_muc_room(SERVICE, "coven", b"dropped").await?;
        drop(writer);
        assert!(
            rooms(&storage.begin_read().await?, SERVICE)
                .await?
                .is_empty()
        );

        let empty = storage.begin_read().await?;
        let mut writer = storage.begin_write().await?;
        writer.put_muc_room(SERVICE, "coven", b"old").await?;
        assert!(
            rooms(&storage.begin_read().await?, SERVICE)
                .await?
                .is_empty()
        );
        writer.commit().await?;
        assert!(rooms(&empty, SERVICE).await?.is_empty());

        let old = storage.begin_read().await?;
        for delete in [false, true] {
            let mut writer = storage.begin_write().await?;
            if delete {
                assert!(writer.delete_muc_room(SERVICE, "coven").await?);
            } else {
                writer.put_muc_room(SERVICE, "coven", b"new").await?;
            }
            drop(writer);
            assert_eq!(
                rooms(&storage.begin_read().await?, SERVICE).await?,
                [room("coven", b"old")]
            );
        }

        let mut writer = storage.begin_write().await?;
        writer.put_muc_room(SERVICE, "coven", b"new").await?;
        writer.put_muc_room(SERVICE, "witches", b"witches").await?;
        writer.commit().await?;
        let mut writer = storage.begin_write().await?;
        assert!(writer.delete_muc_room(SERVICE, "witches").await?);
        writer.commit().await?;
        assert_eq!(rooms(&old, SERVICE).await?, [room("coven", b"old")]);
        assert_eq!(
            rooms(&storage.begin_read().await?, SERVICE).await?,
            [room("coven", b"new")]
        );
        Ok(())
    })
}

fn row(jid: &str, value: &[u8]) -> StoredMucAffiliation {
    StoredMucAffiliation {
        jid: Box::from(jid),
        value: Box::from(value),
    }
}

async fn rows(
    reader: &impl MucRoomReads,
    service: &str,
    room: &str,
) -> TestResult<Vec<StoredMucAffiliation>> {
    Ok(reader
        .muc_affiliations_after(service, room, None, NonZeroUsize::MAX)
        .await?)
}

pub(crate) fn muc_affiliations_are_read_per_room_in_address_order_and_paged_once<S: Storage>(
    storage: S,
) -> TestResult {
    block_on(async {
        let rooms = [
            (SERVICE, "coven"),
            (SERVICE, "covens"),
            ("conference.example.org", "coven"),
        ];
        let mut writer = storage.begin_write().await?;
        for (service, room) in rooms {
            for jid in ["witch@shakespeare.lit", "", "crone@shakespeare.lit", "z"] {
                let value = format!("{service}/{room}/{jid}");
                writer
                    .put_muc_affiliation(service, room, jid, value.as_bytes())
                    .await?;
            }
        }
        writer.commit().await?;

        let reader = storage.begin_read().await?;
        for (service, room) in rooms {
            let expected = ["", "crone@shakespeare.lit", "witch@shakespeare.lit", "z"]
                .map(|jid| row(jid, format!("{service}/{room}/{jid}").as_bytes()));
            assert_eq!(rows(&reader, service, room).await?, expected);

            let mut paged = Vec::new();
            let mut after: Option<Box<str>> = None;
            loop {
                let page = reader
                    .muc_affiliations_after(
                        service,
                        room,
                        after.as_deref(),
                        NonZeroUsize::new(3).ok_or("zero limit")?,
                    )
                    .await?;
                after = page.last().map(|row| row.jid.clone());
                let last = page.len() < 3;
                paged.extend(page);
                if last {
                    break;
                }
            }
            assert_eq!(paged, expected);
            assert_eq!(
                reader
                    .muc_affiliations_after(service, room, Some("d"), NonZeroUsize::MIN)
                    .await?,
                [row(
                    "witch@shakespeare.lit",
                    format!("{service}/{room}/witch@shakespeare.lit").as_bytes()
                )]
            );
        }
        assert!(rows(&reader, SERVICE, "cove").await?.is_empty());
        assert!(
            rows(&reader, "conference.example", "coven")
                .await?
                .is_empty()
        );
        assert!(rooms_after(&reader, SERVICE, None).await?.is_empty());
        Ok(())
    })
}

pub(crate) fn a_muc_affiliation_put_replaces_and_a_delete_reports_existence_once<S: Storage>(
    storage: S,
) -> TestResult {
    block_on(async {
        let mut writer = storage.begin_write().await?;
        writer
            .put_muc_affiliation(SERVICE, "coven", "witch@shakespeare.lit", b"\x03old")
            .await?;
        writer
            .put_muc_affiliation(SERVICE, "coven", "witch@shakespeare.lit", b"\x02")
            .await?;
        assert_eq!(
            rows(&writer, SERVICE, "coven").await?,
            [row("witch@shakespeare.lit", b"\x02")]
        );
        writer.commit().await?;

        let mut writer = storage.begin_write().await?;
        for existed in [true, false] {
            assert_eq!(
                writer
                    .delete_muc_affiliation(SERVICE, "coven", "witch@shakespeare.lit")
                    .await?,
                existed
            );
        }
        assert!(
            !writer
                .delete_muc_affiliation(SERVICE, "absent", "witch@shakespeare.lit")
                .await?
        );
        writer.commit().await?;
        assert!(
            rows(&storage.begin_read().await?, SERVICE, "coven")
                .await?
                .is_empty()
        );
        Ok(())
    })
}

pub(crate) fn a_muc_affiliation_over_the_byte_limit_is_refused_and_writes_nothing<S: Storage>(
    storage: S,
) -> TestResult {
    block_on(async {
        let largest = vec![b'a'; MAX_MUC_AFFILIATION_BYTES];
        let oversized = vec![b'b'; MAX_MUC_AFFILIATION_BYTES + 1];
        assert_eq!(oversized.len(), 258);
        let mut writer = storage.begin_write().await?;
        writer
            .put_muc_affiliation(SERVICE, "coven", "crone@shakespeare.lit", &largest)
            .await?;
        for jid in ["crone@shakespeare.lit", "witch@shakespeare.lit"] {
            let error = writer
                .put_muc_affiliation(SERVICE, "coven", jid, &oversized)
                .await
                .expect_err("oversized affiliation accepted");
            assert!(matches!(error, MucRoomError::TooLarge));
        }
        writer.commit().await?;
        assert_eq!(
            rows(&storage.begin_read().await?, SERVICE, "coven").await?,
            [row("crone@shakespeare.lit", &largest)]
        );
        Ok(())
    })
}

pub(crate) fn deleting_a_muc_room_removes_its_affiliations_and_only_its_own<S: Storage>(
    storage: S,
) -> TestResult {
    block_on(async {
        let mut writer = storage.begin_write().await?;
        writer.put_muc_room(SERVICE, "coven", b"coven").await?;
        writer.put_muc_room(SERVICE, "covens", b"covens").await?;
        for room in ["coven", "covens", "cove", "unrecorded"] {
            for jid in ["", "witch@shakespeare.lit"] {
                writer
                    .put_muc_affiliation(SERVICE, room, jid, room.as_bytes())
                    .await?;
            }
        }
        writer
            .put_muc_affiliation(
                "conference.example.org",
                "coven",
                "witch@shakespeare.lit",
                b"",
            )
            .await?;
        writer.commit().await?;

        let mut writer = storage.begin_write().await?;
        assert!(writer.delete_muc_room(SERVICE, "coven").await?);
        assert!(!writer.delete_muc_room(SERVICE, "unrecorded").await?);
        writer.commit().await?;

        let reader = storage.begin_read().await?;
        assert_eq!(rooms(&reader, SERVICE).await?, [room("covens", b"covens")]);
        for gone in ["coven", "unrecorded"] {
            assert!(rows(&reader, SERVICE, gone).await?.is_empty());
        }
        for kept in ["covens", "cove"] {
            assert_eq!(
                rows(&reader, SERVICE, kept).await?,
                [
                    row("", kept.as_bytes()),
                    row("witch@shakespeare.lit", kept.as_bytes())
                ]
            );
        }
        assert_eq!(
            rows(&reader, "conference.example.org", "coven").await?,
            [row("witch@shakespeare.lit", b"")]
        );
        Ok(())
    })
}

pub(crate) fn dropping_a_muc_write_leaves_records_and_affiliations_unchanged<S: Storage>(
    storage: S,
) -> TestResult {
    block_on(async {
        let mut writer = storage.begin_write().await?;
        writer.put_muc_room(SERVICE, "coven", b"old").await?;
        writer
            .put_muc_affiliation(SERVICE, "coven", "witch@shakespeare.lit", b"\x03")
            .await?;
        writer.commit().await?;

        let mut writer = storage.begin_write().await?;
        writer.put_muc_room(SERVICE, "coven", b"new").await?;
        writer
            .put_muc_affiliation(SERVICE, "coven", "witch@shakespeare.lit", b"\x01")
            .await?;
        writer
            .put_muc_affiliation(SERVICE, "coven", "crone@shakespeare.lit", b"\x02")
            .await?;
        drop(writer);
        let mut writer = storage.begin_write().await?;
        assert!(
            writer
                .delete_muc_affiliation(SERVICE, "coven", "witch@shakespeare.lit")
                .await?
        );
        drop(writer);
        let mut writer = storage.begin_write().await?;
        assert!(writer.delete_muc_room(SERVICE, "coven").await?);
        drop(writer);

        let reader = storage.begin_read().await?;
        assert_eq!(rooms(&reader, SERVICE).await?, [room("coven", b"old")]);
        assert_eq!(
            rows(&reader, SERVICE, "coven").await?,
            [row("witch@shakespeare.lit", b"\x03")]
        );
        Ok(())
    })
}
