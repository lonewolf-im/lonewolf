// SPDX-License-Identifier: Apache-2.0

use std::error::Error;
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::Arc;
use std::time::SystemTime;

use futures_channel::oneshot;
use lonewolf_auth::scram::{
    SCRAM_POLICY_ITERATIONS, ScramCredentials, ScramSha1Verifier, ScramVerifier,
};
use lonewolf_extension::archive::{
    ArchiveDirection, ArchiveHandler, ArchiveId, ArchiveReport, ArchiveRequest, PrepareFuture,
    PreparedEntry,
};
use lonewolf_extension::delivery::{DeliveryFuture, DeliveryHandle, HandlerError};
use lonewolf_extension::observer::{MessageEvent, MessageObserver, MessageOutcome, MessageRole};
use lonewolf_extension::{Extension, RegistrationError, Slots};
use lonewolf_storage::account::{AccountKey, AccountWrites, NewAccount};
use lonewolf_storage::archive::{ArchiveOrder, ArchivePage, ArchiveRange, ArchiveReads};
use lonewolf_storage::{RedbStorage, Storage, WriteTransaction};
use lonewolf_util::arena::{Arena, GlobalChunkAllocator};
use parking_lot::Mutex as PlMutex;
use prometheus_client::encoding::text::encode;
use prometheus_client::registry::Registry;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
pub(crate) type Prepared = Result<Option<PreparedEntry>, HandlerError>;

pub(crate) const ARCHIVE: &str = "test-archive";
pub(crate) const WATCHER: &str = "test-watcher";

pub(crate) const MAX_ARCHIVE_BYTES: NonZeroU64 = NonZeroU64::new(1_048_576).unwrap();

pub(crate) fn prepared_entry() -> PreparedEntry {
    PreparedEntry {
        peer: "peer@example.net".into(),
        meta: Box::new([]),
        payload: Box::from(*b"payload"),
        max_bytes: MAX_ARCHIVE_BYTES,
    }
}

pub(crate) async fn create_accounts(storage: &RedbStorage, accounts: &[&AccountKey]) -> TestResult {
    let mut transaction = storage.begin_write().await?;
    for account in accounts {
        transaction
            .create_account(NewAccount {
                key: (*account).clone(),
                credentials: ScramCredentials::new(ScramVerifier::Sha1(ScramSha1Verifier::new(
                    [11; 16],
                    SCRAM_POLICY_ITERATIONS,
                    [12; 20],
                    [13; 20],
                ))),
            })
            .await?;
    }
    transaction.commit().await?;
    Ok(())
}

/// Counts the write transactions that the store has opened.
pub(crate) fn write_count(storage: &RedbStorage) -> TestResult<u64> {
    let mut registry = Registry::default();
    let waits = storage.metrics().write_wait_duration().clone();
    registry.register("waits", "Waits.", waits);
    let mut output = String::new();
    encode(&mut output, &registry)?;
    let count = output
        .lines()
        .find_map(|line| line.strip_prefix("waits_count "))
        .ok_or("no histogram count")?;
    Ok(count.parse()?)
}

/// Returns the IDs of the account's archive, oldest first.
pub(crate) async fn archive_ids(storage: &RedbStorage, owner: &str) -> TestResult<Vec<ArchiveId>> {
    let records = archive_records(storage, owner).await?;
    Ok(records.into_iter().map(|(id, _)| id).collect())
}

/// Returns the ID, metadata and payload of each entry, oldest first.
pub(crate) async fn archive_records(
    storage: &RedbStorage,
    owner: &str,
) -> TestResult<Vec<(ArchiveId, String)>> {
    let range = ArchiveRange {
        from: 0,
        through: u64::MAX,
        peer: None,
    };
    let limit = NonZeroUsize::new(1_024).ok_or("limit")?;
    let page = storage
        .begin_read()
        .await?
        .archive_page(
            owner,
            range,
            ArchiveOrder::OldestFirst,
            limit,
            NonZeroUsize::MAX,
            ArchivePage::default(),
        )
        .await
        .map_err(|error| format!("{error:?}"))?;
    Ok(page
        .iter()
        .map(|(header, record)| (header.id, String::from_utf8_lossy(record).into_owned()))
        .collect())
}

pub(crate) struct Gate {
    entered: oneshot::Sender<()>,
    resume: oneshot::Receiver<()>,
}

impl Gate {
    pub(crate) fn new() -> (Self, oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (entered, reached) = oneshot::channel();
        let (resume, waiting) = oneshot::channel();
        let gate = Self {
            entered,
            resume: waiting,
        };
        (gate, reached, resume)
    }

    pub(crate) async fn pass(self) {
        let _ = self.entered.send(());
        let _ = self.resume.await;
    }
}

#[derive(Debug, PartialEq)]
pub(crate) struct Request {
    pub(crate) owner: String,
    pub(crate) direction: ArchiveDirection,
    pub(crate) peer: String,
    pub(crate) received_at: SystemTime,
    /// Whether the scratch space is wiped when it is released.
    pub(crate) wipes: bool,
}

pub(crate) struct Archive {
    prepare: Box<dyn Fn(&str) -> Prepared + Send + Sync>,
    pub(crate) gate: PlMutex<Option<Gate>>,
    pub(crate) requests: PlMutex<Vec<Request>>,
    pub(crate) reports: PlMutex<Vec<(String, ArchiveReport)>>,
}

impl Archive {
    pub(crate) fn new(prepare: impl Fn(&str) -> Prepared + Send + Sync + 'static) -> Self {
        Self {
            prepare: Box::new(prepare),
            gate: PlMutex::default(),
            requests: PlMutex::default(),
            reports: PlMutex::default(),
        }
    }

    pub(crate) fn take_reports(&self) -> Vec<(String, ArchiveReport)> {
        std::mem::take(&mut self.reports.lock())
    }
}

impl Extension<GlobalChunkAllocator, RedbStorage> for Archive {
    fn name(&self) -> &'static str {
        ARCHIVE
    }

    fn register(
        self: Arc<Self>,
        _: &str,
        slots: &mut Slots<'_, GlobalChunkAllocator, RedbStorage>,
    ) -> Result<(), RegistrationError> {
        slots.archive(self)
    }
}

impl ArchiveHandler<GlobalChunkAllocator> for Archive {
    fn prepare<'a>(
        &'a self,
        request: ArchiveRequest<'a, GlobalChunkAllocator>,
        scratch: &'a mut Arena<GlobalChunkAllocator>,
    ) -> PrepareFuture<'a> {
        self.requests.lock().push(Request {
            owner: request.owner.as_str().into(),
            direction: request.direction,
            peer: request.peer.as_str().into(),
            received_at: request.received_at,
            wipes: scratch.wipes_on_release(),
        });
        let gate = self.gate.lock().take();
        Box::pin(async move {
            if let Some(gate) = gate {
                gate.pass().await;
            }
            (self.prepare)(request.owner.as_str())
        })
    }

    fn report(&self, owner: &AccountKey, report: ArchiveReport) {
        self.reports.lock().push((owner.as_str().into(), report));
    }
}

#[derive(Default)]
pub(crate) struct Watcher {
    pub(crate) events: PlMutex<Vec<(MessageRole, MessageOutcome, Option<ArchiveId>)>>,
    pub(crate) gates: PlMutex<Vec<(MessageRole, Gate)>>,
}

impl Extension<GlobalChunkAllocator, RedbStorage> for Watcher {
    fn name(&self) -> &'static str {
        WATCHER
    }

    fn register(
        self: Arc<Self>,
        _: &str,
        slots: &mut Slots<'_, GlobalChunkAllocator, RedbStorage>,
    ) -> Result<(), RegistrationError> {
        slots.message_observer(self);
        Ok(())
    }
}

impl MessageObserver<GlobalChunkAllocator, RedbStorage> for Watcher {
    fn observe<'a>(
        &'a self,
        event: MessageEvent<'a, GlobalChunkAllocator>,
        _: &'a RedbStorage,
        _: &'a dyn DeliveryHandle<GlobalChunkAllocator>,
    ) -> DeliveryFuture<'a> {
        self.events
            .lock()
            .push((event.role, event.outcome, event.archived));
        let mut gates = self.gates.lock();
        let gate = gates
            .iter()
            .position(|(role, _)| *role == event.role)
            .map(|index| gates.remove(index).1);
        Box::pin(async move {
            if let Some(gate) = gate {
                gate.pass().await;
            }
            Ok(())
        })
    }
}
