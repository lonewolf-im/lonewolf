// SPDX-License-Identifier: Apache-2.0

mod entries;
mod metrics;
mod options;
mod selection;
mod shortage;
mod wipe;

use std::collections::BTreeMap;
use std::error::Error;
use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use std::time::UNIX_EPOCH;

use futures_executor::block_on;
use lonewolf_auth::scram::{
    SCRAM_POLICY_ITERATIONS, ScramCredentials, ScramSha1Verifier, ScramVerifier,
};
use lonewolf_storage::account::{AccountKey, AccountWrites, NewAccount};
use lonewolf_storage::archive::{
    ArchiveAppend, ArchiveGuard, ArchiveOrder, ArchivePage, ArchiveRange, ArchiveReads,
    NewArchiveEntry, StoredArchiveEntry,
};
use lonewolf_storage::{RedbStorage, Storage, WriteTransaction};
use lonewolf_util::arena::{Arena, ArenaConfig, GlobalChunkAllocator};
use lonewolf_xmpp::jid::Jid;
use lonewolf_xmpp::stanza::{NodeRef, RoutedStanza};

use super::entry::{AccountMeta, MAX_PAYLOAD_BYTES};
use super::{Mam, MamLimits};
use crate::archive::{ArchiveDirection, ArchiveHandler, ArchiveReport, ArchiveRequest};
use crate::retained;
use crate::tests::from_stream;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type Message = RoutedStanza<GlobalChunkAllocator>;

const LOCAL_DOMAIN: &str = "capulet.example";
pub(super) const JULIET: &str = "juliet@capulet.example";
pub(super) const NURSE: &str = "nurse@capulet.example";

fn meta(entry: &StoredArchiveEntry) -> TestResult<AccountMeta<'_>> {
    AccountMeta::decode(&entry.meta).ok_or_else(|| "undecodable metadata".into())
}

fn children(entry: &StoredArchiveEntry) -> TestResult<Vec<String>> {
    let payload = std::str::from_utf8(&entry.payload)?;
    let parsed = retained::parse(payload, MAX_PAYLOAD_BYTES)?.ok_or("empty payload")?;
    let root = parsed.value().resolve(parsed.arena())?;
    root.children()?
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

pub(super) fn key(jid: &str) -> TestResult<AccountKey> {
    let mut arena = Arena::<GlobalChunkAllocator>::try_new(ArenaConfig::default())?;
    let jid = Jid::parse_in(jid, &mut arena)?;
    Ok(AccountKey::try_from(jid.resolve(&arena)?)?)
}

pub(super) struct Rig {
    pub(super) storage: RedbStorage,
    pub(super) mam: Mam,
    _directory: tempfile::TempDir,
}

impl Rig {
    pub(super) fn new() -> TestResult<Self> {
        Self::with_limits(BTreeMap::new())
    }

    pub(super) fn with_limits(limits: BTreeMap<Box<str>, MamLimits>) -> TestResult<Self> {
        block_on(async {
            let directory = tempfile::tempdir()?;
            let storage = RedbStorage::open(directory.path().join("lonewolf.dat"))?;
            let mut transaction = storage.begin_write().await?;
            for owner in [JULIET, NURSE] {
                transaction
                    .create_account(NewAccount {
                        key: key(owner)?,
                        credentials: ScramCredentials::new(ScramVerifier::Sha1(
                            ScramSha1Verifier::new(
                                [11; 16],
                                SCRAM_POLICY_ITERATIONS,
                                [12; 20],
                                [13; 20],
                            ),
                        )),
                    })
                    .await?;
            }
            transaction.commit().await?;
            Ok(Self {
                storage,
                mam: Mam::new(limits),
                _directory: directory,
            })
        })
    }

    fn send(&self, xml: &str) -> TestResult {
        self.route(&from_stream("jabber:client", xml))
    }

    /// Archives an accepted message as the server does: for its local sender, and for its local recipient when that is
    /// another account.
    fn route(&self, stanza: &Message) -> TestResult {
        for (owner, entry) in self.prepare(stanza)? {
            let outcomes = block_on(self.storage.append_archive(vec![entry]))
                .map_err(|error| format!("{error:?}"))?;
            for outcome in outcomes {
                let report = match outcome {
                    ArchiveAppend::Stored { evicted, .. } => ArchiveReport::Stored { evicted },
                    ArchiveAppend::GuardMissing => ArchiveReport::NoAccount,
                    ArchiveAppend::TooLarge => ArchiveReport::TooLarge,
                };
                ArchiveHandler::<GlobalChunkAllocator>::report(&self.mam, &owner, report);
            }
        }
        Ok(())
    }

    /// The entries of a message with their owners. They carry no time of receipt.
    pub(super) fn prepare(
        &self,
        stanza: &Message,
    ) -> TestResult<Vec<(AccountKey, NewArchiveEntry)>> {
        let view = stanza.resolve()?;
        let from = view.from()?.ok_or("no sender")?;
        let to = view.to()?.ok_or("no recipient")?;
        let same_account = from.bare().as_str() == to.bare().as_str();
        let mut entries = Vec::new();
        for (owner, direction, peer) in [
            (from, ArchiveDirection::Sent, to),
            (to, ArchiveDirection::Received, from),
        ] {
            if owner.domainpart() != LOCAL_DOMAIN
                || (same_account && direction == ArchiveDirection::Received)
            {
                continue;
            }
            let owner = key(owner.bare().as_str())?;
            let mut scratch = Arena::try_new(ArenaConfig::default())?;
            let request = ArchiveRequest {
                owner: &owner,
                direction,
                peer,
                stanza,
                received_at: UNIX_EPOCH,
            };
            let prepared = block_on(self.mam.prepare(request, &mut scratch));
            let Some(entry) = prepared.map_err(|error| format!("{error:?}"))? else {
                continue;
            };
            let entry = NewArchiveEntry {
                archive: owner.as_str().into(),
                guard: ArchiveGuard::Account(owner.clone()),
                received_at: 0,
                peer: entry.peer,
                meta: entry.meta,
                payload: entry.payload,
                max_bytes: entry.max_bytes,
            };
            entries.push((owner, entry));
        }
        Ok(entries)
    }

    fn entries(&self, archive: &str) -> TestResult<Vec<StoredArchiveEntry>> {
        block_on(async {
            let reader = self.storage.begin_read().await?;
            let range = ArchiveRange {
                from: 0,
                through: u64::MAX,
                peer: None,
            };
            let page = reader
                .archive_page(
                    archive,
                    range,
                    ArchiveOrder::OldestFirst,
                    NonZeroUsize::new(1_024).ok_or("limit")?,
                    NonZeroUsize::MAX,
                    ArchivePage::default(),
                )
                .await
                .map_err(|error| format!("{error:?}"))?;
            let mut entries = Vec::new();
            for (header, _) in page.iter() {
                let entry = reader.archive_entry(archive, header.id).await;
                entries.push(
                    entry
                        .map_err(|error| format!("{error:?}"))?
                        .ok_or("no entry")?,
                );
            }
            Ok(entries)
        })
    }

    fn counts(&self) -> TestResult<(usize, usize)> {
        Ok((self.entries(JULIET)?.len(), self.entries(NURSE)?.len()))
    }

    pub(super) fn samples(&self) -> TestResult<Vec<String>> {
        metrics::samples(&self.mam.metrics)
    }
}

pub(super) fn byte_limit(bytes: u64) -> TestResult<BTreeMap<Box<str>, MamLimits>> {
    let limits = MamLimits {
        max_archive_bytes: NonZeroU64::new(bytes).ok_or("limit")?,
        ..MamLimits::default()
    };
    Ok(BTreeMap::from([(LOCAL_DOMAIN.into(), limits)]))
}

pub(super) fn retention(days: u32) -> TestResult<BTreeMap<Box<str>, MamLimits>> {
    let limits = MamLimits {
        retention_days: NonZeroU32::new(days).ok_or("retention")?,
        ..MamLimits::default()
    };
    Ok(BTreeMap::from([(LOCAL_DOMAIN.into(), limits)]))
}
