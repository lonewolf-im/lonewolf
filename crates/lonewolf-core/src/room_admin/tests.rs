// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, VecDeque};
use std::error::Error;
use std::future::{Future, pending, ready};
use std::num::NonZeroUsize;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use compio::runtime::Runtime;
use futures_channel::oneshot;
use futures_util::future::join;
use futures_util::poll;
use lonewolf_admin::{
    ConferenceRoom, ConferenceRoomState, ConferenceRooms, RoomDestroyed, RoomPage, RoomSummary,
    RoomsError,
};
use lonewolf_extension::ExtensionFuture;
use lonewolf_extension::delivery::HandlerError;
use lonewolf_extension::service::{
    RoomDestruction, RoomFacts, ServiceContext, ServiceHandler, ServiceRoom, ServiceRoomState,
};
use lonewolf_storage::muc::MucRoomWrites;
use lonewolf_storage::{RedbStorage, Storage, StorageError, StorageErrorKind, WriteTransaction};
use lonewolf_util::arena::GlobalChunkAllocator;
use lonewolf_xmpp::stanza::RoutedStanza;
use parking_lot::Mutex as PlMutex;
use redb::Database;
use redb::backends::InMemoryBackend;

use super::{DESTROY_WAIT, RoomAdmin, channel, run};
use crate::clock::FrozenClock;
use crate::config::Config;
use crate::hosts::Hosts;
use crate::router::local::LocalRouter;
use crate::router::{Router, ServiceRoute};
use crate::test_time::timeout;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const DOMAIN: &str = "conference.localhost";
const GONE: &str = "conference.gone.localhost";

#[derive(Debug, Eq, PartialEq)]
enum Call {
    Rooms {
        domain: Box<str>,
        after: Option<Box<str>>,
        limit: NonZeroUsize,
    },
    Destroy {
        domain: Box<str>,
        room: Box<str>,
        reason: Option<Box<str>>,
    },
}

enum Scripted {
    Absent,
    Destroyed,
    Ending(Option<bool>),
    Stuck { entered: oneshot::Sender<()> },
    Failed(StorageErrorKind),
}

#[derive(Default)]
struct FakeService {
    rooms: Option<Result<Vec<ServiceRoom>, StorageErrorKind>>,
    destructions: PlMutex<VecDeque<Scripted>>,
    calls: PlMutex<Vec<Call>>,
}

impl FakeService {
    fn destroying(destructions: impl IntoIterator<Item = Scripted>) -> Self {
        Self {
            destructions: PlMutex::new(destructions.into_iter().collect()),
            ..Self::default()
        }
    }
}

impl ServiceHandler<GlobalChunkAllocator, RedbStorage> for FakeService {
    fn route<'a>(
        &'a self,
        _stanza: RoutedStanza<GlobalChunkAllocator>,
        _context: ServiceContext<'a, GlobalChunkAllocator, RedbStorage>,
    ) -> ExtensionFuture<'a, Result<(), HandlerError>> {
        Box::pin(ready(Ok(())))
    }

    fn rooms<'a>(
        &'a self,
        domain: &'a str,
        _storage: &'a RedbStorage,
        after: Option<&'a str>,
        limit: NonZeroUsize,
    ) -> Option<ExtensionFuture<'a, Result<Vec<ServiceRoom>, StorageError>>> {
        let rooms = self.rooms.clone()?.map_err(StorageError::new);
        self.calls.lock().push(Call::Rooms {
            domain: Box::from(domain),
            after: after.map(Box::from),
            limit,
        });
        Some(Box::pin(ready(rooms)))
    }

    fn destroy_room<'a>(
        &'a self,
        domain: &'a str,
        _storage: &'a RedbStorage,
        room: &'a str,
        reason: Option<&'a str>,
    ) -> Option<ExtensionFuture<'a, Result<RoomDestruction, StorageError>>> {
        let destruction = match self.destructions.lock().pop_front()? {
            Scripted::Absent => Ok(RoomDestruction::Absent),
            Scripted::Destroyed => Ok(RoomDestruction::Destroyed),
            Scripted::Ending(verdict) => Ok(RoomDestruction::Ending(Box::pin(ready(verdict)))),
            Scripted::Stuck { entered } => Ok(RoomDestruction::Ending(Box::pin(async move {
                let _ = entered.send(());
                pending().await
            }))),
            Scripted::Failed(kind) => Err(StorageError::new(kind)),
        };
        self.calls.lock().push(Call::Destroy {
            domain: Box::from(domain),
            room: Box::from(room),
            reason: reason.map(Box::from),
        });
        Some(Box::pin(ready(destruction)))
    }
}

fn run_test(test: impl Future<Output = TestResult>) -> TestResult {
    Runtime::new()?.block_on(timeout(Duration::from_secs(5), test))?
}

fn storage() -> TestResult<RedbStorage> {
    Ok(RedbStorage::new(
        Database::builder()
            .set_cache_size(1024 * 1024)
            .create_with_backend(InMemoryBackend::new())?,
    )?)
}

fn router(service: Option<Arc<FakeService>>) -> TestResult<Router<GlobalChunkAllocator>> {
    let mut config = Config::default();
    for host in config.hosts.values_mut() {
        host.extensions.clear();
    }
    let hosts = Hosts::new(&config.hosts, config.xmpp.default_host.as_deref())?;
    let router = Router::new(hosts, LocalRouter::new(GlobalChunkAllocator));
    Ok(match service {
        Some(service) => router.with_services(BTreeMap::from([(
            DOMAIN.to_owned(),
            ServiceRoute::extension(Arc::from(DOMAIN), service),
        )])),
        None => router,
    })
}

/// Drops the admin side after `requests`, so returning at all shows that the task ended.
async fn serve<T>(
    storage: &RedbStorage,
    router: &Router<GlobalChunkAllocator>,
    requests: impl AsyncFnOnce(&RoomAdmin) -> T,
) -> T {
    let (admin, receiver) = channel();
    let handle = router.handle();
    let ((), output) = join(run(receiver, storage, &handle), async move {
        let output = requests(&admin).await;
        drop(admin);
        output
    })
    .await;
    output
}

fn limit(value: usize) -> TestResult<NonZeroUsize> {
    Ok(NonZeroUsize::new(value).ok_or("zero limit")?)
}

fn record(owner: &str) -> TestResult<Vec<u8>> {
    let mut record = vec![1];
    record.extend_from_slice(&u16::try_from(owner.len())?.to_be_bytes());
    record.extend_from_slice(owner.as_bytes());
    Ok(record)
}

async fn put_room(storage: &RedbStorage, domain: &str, room: &str, record: &[u8]) -> TestResult {
    let mut transaction = storage.begin_write().await?;
    transaction.put_muc_room(domain, room, record).await?;
    transaction.commit().await?;
    Ok(())
}

fn stored_summary() -> RoomSummary {
    RoomSummary {
        owners: Box::new([Box::from("alice@localhost")]),
        persistent: true,
        public: false,
        occupants: 0,
    }
}

fn conference_room(room: &str, state: ConferenceRoomState) -> ConferenceRoom {
    ConferenceRoom {
        room: Box::from(room),
        state,
    }
}

fn storage_kind<T>(result: Result<T, RoomsError>) -> Option<StorageErrorKind> {
    match result {
        Err(RoomsError::Storage(error)) => Some(error.kind()),
        _ => None,
    }
}

#[test]
fn list_uses_the_domain_handler_and_reports_configured() -> TestResult {
    run_test(async {
        let storage = storage()?;
        let service = Arc::new(FakeService {
            rooms: Some(Ok(vec![
                ServiceRoom {
                    room: Box::from("coven"),
                    state: ServiceRoomState::Live(RoomFacts {
                        owners: Box::new([
                            Box::from("alice@localhost"),
                            Box::from("bob@localhost"),
                        ]),
                        persistent: false,
                        public: true,
                        occupants: 2,
                    }),
                },
                ServiceRoom {
                    room: Box::from("heath"),
                    state: ServiceRoomState::Stored(RoomFacts {
                        owners: Box::new([Box::from("alice@localhost")]),
                        persistent: true,
                        public: false,
                        occupants: 0,
                    }),
                },
                ServiceRoom {
                    room: Box::from("mire"),
                    state: ServiceRoomState::Undecodable,
                },
            ])),
            ..FakeService::default()
        });
        let router = router(Some(Arc::clone(&service)))?;
        let three = limit(3)?;

        let page = serve(&storage, &router, async |admin| {
            admin.rooms(DOMAIN, Some("cave"), three).await
        })
        .await?;

        assert_eq!(
            page,
            RoomPage {
                configured: true,
                rooms: vec![
                    conference_room(
                        "coven",
                        ConferenceRoomState::Live(RoomSummary {
                            owners: Box::new([
                                Box::from("alice@localhost"),
                                Box::from("bob@localhost"),
                            ]),
                            persistent: false,
                            public: true,
                            occupants: 2,
                        }),
                    ),
                    conference_room("heath", ConferenceRoomState::Stored(stored_summary())),
                    conference_room("mire", ConferenceRoomState::Undecodable),
                ],
            }
        );
        assert_eq!(
            *service.calls.lock(),
            [Call::Rooms {
                domain: Box::from(DOMAIN),
                after: Some(Box::from("cave")),
                limit: three,
            }]
        );
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn list_reads_storage_for_a_domain_without_a_handler() -> TestResult {
    run_test(async {
        let storage = storage()?;
        put_room(&storage, GONE, "coven", &record("alice@localhost")?).await?;
        put_room(&storage, GONE, "broken", &[0xff]).await?;
        let router = router(Some(Arc::new(FakeService::default())))?;

        let ten = limit(10)?;

        let page = serve(&storage, &router, async |admin| {
            admin.rooms(GONE, None, ten).await
        })
        .await?;

        assert_eq!(
            page,
            RoomPage {
                configured: false,
                rooms: vec![
                    conference_room("broken", ConferenceRoomState::Undecodable),
                    conference_room("coven", ConferenceRoomState::Stored(stored_summary())),
                ],
            }
        );
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn list_reads_storage_when_the_handler_holds_no_rooms() -> TestResult {
    run_test(async {
        let storage = storage()?;
        put_room(&storage, DOMAIN, "coven", &record("alice@localhost")?).await?;
        let router = router(Some(Arc::new(FakeService::default())))?;

        let ten = limit(10)?;

        let page = serve(&storage, &router, async |admin| {
            admin.rooms(DOMAIN, None, ten).await
        })
        .await?;

        assert_eq!(
            page,
            RoomPage {
                configured: false,
                rooms: vec![conference_room(
                    "coven",
                    ConferenceRoomState::Stored(stored_summary()),
                )],
            }
        );
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn destroy_maps_each_outcome() -> TestResult {
    run_test(async {
        let storage = storage()?;
        let service = Arc::new(FakeService::destroying([
            Scripted::Absent,
            Scripted::Destroyed,
            Scripted::Ending(Some(true)),
            Scripted::Ending(Some(false)),
            Scripted::Ending(None),
        ]));
        let router = router(Some(Arc::clone(&service)))?;

        let outcomes = serve(&storage, &router, async |admin| {
            let mut outcomes = Vec::new();
            for (room, reason) in [
                ("absent", None),
                ("dormant", Some("Closed by the operator")),
                ("ended", None),
                ("vanished", None),
                ("stopped", None),
            ] {
                outcomes.push(admin.destroy(DOMAIN, room, reason).await?);
            }
            Ok::<_, RoomsError>(outcomes)
        })
        .await?;

        assert_eq!(
            outcomes,
            [
                RoomDestroyed::NotFound,
                RoomDestroyed::Done,
                RoomDestroyed::Done,
                RoomDestroyed::NotFound,
                RoomDestroyed::Pending,
            ]
        );
        let calls = std::mem::take(&mut *service.calls.lock());
        assert_eq!(calls.len(), 5, "{calls:?}");
        assert_eq!(
            calls[1],
            Call::Destroy {
                domain: Box::from(DOMAIN),
                room: Box::from("dormant"),
                reason: Some(Box::from("Closed by the operator")),
            }
        );
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn destroy_answers_pending_when_the_room_does_not_end_in_time() -> TestResult {
    let clock = FrozenClock::start();
    run_test(async {
        let storage = storage()?;
        let (entered, waiting) = oneshot::channel();
        let service = Arc::new(FakeService::destroying([
            Scripted::Stuck { entered },
            Scripted::Destroyed,
        ]));
        let router = router(Some(service))?;

        let (stuck, next) = serve(&storage, &router, async |admin| {
            let (stuck, waited) = join(admin.destroy(DOMAIN, "busy", None), async {
                let entered = waiting.await;
                clock.advance(DESTROY_WAIT);
                entered
            })
            .await;
            waited?;
            Ok::<_, Box<dyn Error>>((stuck?, admin.destroy(DOMAIN, "dormant", None).await?))
        })
        .await?;

        assert_eq!(stuck, RoomDestroyed::Pending);
        assert_eq!(next, RoomDestroyed::Done);
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn destroy_on_a_domain_without_a_handler_deletes_the_stored_record() -> TestResult {
    run_test(async {
        let storage = storage()?;
        put_room(&storage, GONE, "coven", &record("alice@localhost")?).await?;
        let router = router(None)?;

        let (first, second) = serve(&storage, &router, async |admin| {
            Ok::<_, RoomsError>((
                admin.destroy(GONE, "coven", Some("Moved")).await?,
                admin.destroy(GONE, "coven", Some("Moved")).await?,
            ))
        })
        .await?;

        assert_eq!(first, RoomDestroyed::Done);
        assert_eq!(second, RoomDestroyed::NotFound);
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn accepted_destroy_finishes_after_the_caller_goes_away() -> TestResult {
    run_test(async {
        let storage = storage()?;
        put_room(&storage, GONE, "coven", &record("alice@localhost")?).await?;
        let router = router(None)?;
        let ten = limit(10)?;

        let page = serve(&storage, &router, async |admin| {
            {
                let mut destroy = pin!(admin.destroy(GONE, "coven", None));
                assert!(poll!(&mut destroy).is_pending());
            }
            admin.rooms(GONE, None, ten).await
        })
        .await?;

        assert_eq!(
            page,
            RoomPage {
                configured: false,
                rooms: Vec::new(),
            }
        );
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn storage_errors_pass_through() -> TestResult {
    run_test(async {
        let storage = storage()?;
        let service = Arc::new(FakeService {
            rooms: Some(Err(StorageErrorKind::Unavailable)),
            ..FakeService::destroying([Scripted::Failed(StorageErrorKind::Unavailable)])
        });
        let router = router(Some(service))?;
        let ten = limit(10)?;

        let (listed, destroyed) = serve(&storage, &router, async |admin| {
            (
                admin.rooms(DOMAIN, None, ten).await,
                admin.destroy(DOMAIN, "coven", None).await,
            )
        })
        .await;

        assert_eq!(storage_kind(listed), Some(StorageErrorKind::Unavailable));
        assert_eq!(storage_kind(destroyed), Some(StorageErrorKind::Unavailable));
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn run_ends_when_the_admin_side_is_dropped() -> TestResult {
    run_test(async {
        let storage = storage()?;
        let router = router(None)?;
        let (admin, requests) = channel();
        drop(admin);

        run(requests, &storage, &router.handle()).await;

        router.shutdown().await?;
        Ok(())
    })
}
