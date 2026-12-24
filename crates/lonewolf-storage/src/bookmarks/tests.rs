// SPDX-License-Identifier: Apache-2.0

use std::error::Error;

use futures_executor::block_on;

use super::{BookmarkError, BookmarkReads, BookmarkSource, BookmarkWrites};
use crate::account::AccountKey;
use crate::tests::{TestResult, key};
use crate::{RedbStorage, Storage, StorageError, StorageErrorKind, WriteTransaction};

const SOURCES: [BookmarkSource; 2] = [BookmarkSource::PrivateXml, BookmarkSource::LegacyNode];

async fn mark(storage: &RedbStorage, owner: &AccountKey, source: BookmarkSource) -> TestResult {
    let mut writer = storage.begin_write().await?;
    writer.mark_bookmarks_imported(owner, source).await?;
    writer.commit().await?;
    Ok(())
}

async fn clear(storage: &RedbStorage, owner: &AccountKey) -> TestResult {
    let mut writer = storage.begin_write().await?;
    writer.clear_bookmark_marks(owner).await?;
    writer.commit().await?;
    Ok(())
}

async fn marks(storage: &RedbStorage, owner: &AccountKey) -> TestResult<[bool; 2]> {
    let reader = storage.begin_read().await?;
    let [private_xml, legacy_node] = SOURCES;
    Ok([
        reader.bookmarks_imported(owner, private_xml).await?,
        reader.bookmarks_imported(owner, legacy_node).await?,
    ])
}

#[test]
fn a_mark_is_kept_per_method_until_the_account_is_cleared() -> TestResult {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("storage.redb");
    let alice = key("alice@example.com")?;
    block_on(async {
        let storage = RedbStorage::open(&path)?;
        assert_eq!(marks(&storage, &alice).await?, [false, false]);

        mark(&storage, &alice, BookmarkSource::PrivateXml).await?;
        mark(&storage, &alice, BookmarkSource::PrivateXml).await?;
        assert_eq!(marks(&storage, &alice).await?, [true, false]);
        drop(storage);

        let storage = RedbStorage::open(&path)?;
        assert_eq!(marks(&storage, &alice).await?, [true, false]);
        mark(&storage, &alice, BookmarkSource::LegacyNode).await?;
        assert_eq!(marks(&storage, &alice).await?, [true, true]);

        clear(&storage, &alice).await?;
        assert_eq!(marks(&storage, &alice).await?, [false, false]);
        clear(&storage, &alice).await?;
        TestResult::Ok(())
    })
}

#[test]
fn a_write_transaction_reads_its_own_marks_and_dropping_it_discards_them() -> TestResult {
    let storage = crate::redb::tests::storage()?;
    let alice = key("alice@example.com")?;
    block_on(async {
        let mut writer = storage.begin_write().await?;
        writer
            .mark_bookmarks_imported(&alice, BookmarkSource::LegacyNode)
            .await?;
        assert!(
            writer
                .bookmarks_imported(&alice, BookmarkSource::LegacyNode)
                .await?
        );
        drop(writer);
        assert_eq!(marks(&storage, &alice).await?, [false, false]);
        TestResult::Ok(())
    })
}

#[test]
fn marks_of_accounts_whose_keys_share_a_prefix_are_independent() -> TestResult {
    let storage = crate::redb::tests::storage()?;
    let short = key("alice@example.co")?;
    let long = key("alice@example.com")?;
    block_on(async {
        for (marked, other) in [(&long, &short), (&short, &long)] {
            for source in SOURCES {
                mark(&storage, marked, source).await?;
            }
            assert_eq!(marks(&storage, other).await?, [false, false]);
            clear(&storage, other).await?;
            assert_eq!(marks(&storage, marked).await?, [true, true]);
            clear(&storage, marked).await?;
        }
        TestResult::Ok(())
    })
}

#[test]
fn storage_failures_keep_their_source() {
    let error = BookmarkError::from(StorageError::new(StorageErrorKind::Unavailable));
    assert_eq!(
        error.to_string(),
        "bookmark mark storage failed: storage unavailable"
    );
    assert!(error.source().is_some());
}
