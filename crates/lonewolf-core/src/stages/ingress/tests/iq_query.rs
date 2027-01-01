// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use compio::runtime::Runtime;
use futures_util::future::{Either, select};
use lonewolf_extension::blocking::{Blocking, NAME as BLOCKING};
use lonewolf_extension::delivery::HostLookup;
use lonewolf_extension::iq::{
    IqFuture, IqHandler, IqReply, IqRequest, IqRequestType, IqRoute, IqScope,
};
use lonewolf_extension::policy::{PolicyFuture, PolicyHandler, PolicyRequest, Verdict};
use lonewolf_extension::{Effects, Extension, Extensions, RegistrationError, Slots};
use lonewolf_storage::account::AccountReads;
use lonewolf_storage::blocking::{BlockChange, BlockingWrites};
use lonewolf_storage::roster::RosterJid;
use lonewolf_storage::{RedbRead, RedbStorage, RedbWrite, Storage, WriteTransaction};
use lonewolf_util::arena::{Arena, GlobalChunkAllocator};
use lonewolf_xmpp::jid::Jid;
use lonewolf_xmpp::stanza::{IqType, RoutedStanza, StanzaErrorCondition};
use parking_lot::Mutex as PlMutex;

use super::{TestResult, account};
use crate::archive_fixtures::{Gate, create_accounts, write_count};
use crate::clock::FrozenWall;
use crate::config::Config;
use crate::delivery::WorkGroup;
use crate::hosts::Hosts;
use crate::retention_fixtures::parse;
use crate::router::local::LocalRouter;
use crate::router::{Destination, Router};
use crate::stages::Stage;
use crate::stages::ingress::Origin;
use crate::stages::ingress::iq::{IqDisposition, IqInput, handle};

const NAMESPACE: &str = "urn:test:read-only";

#[derive(Default)]
struct Routes(PlMutex<Vec<(&'static str, SystemTime)>>);

struct Silent;

impl IqHandler<GlobalChunkAllocator, RedbStorage> for Silent {}

/// Answers whether carol's account exists in the view of the request.
#[derive(Default)]
struct Views {
    policy: PlMutex<Option<Gate>>,
    exists: PlMutex<Vec<bool>>,
}

impl Extension<GlobalChunkAllocator, RedbStorage> for Views {
    fn name(&self) -> &'static str {
        "views"
    }

    fn register(
        self: Arc<Self>,
        _: &str,
        slots: &mut Slots<'_, GlobalChunkAllocator, RedbStorage>,
    ) -> Result<(), RegistrationError> {
        slots.policy(self.clone());
        slots.iq_query(
            IqRoute {
                scope: IqScope::Account,
                kind: IqRequestType::Set,
                namespace: NAMESPACE,
                name: "read",
            },
            self,
        )
    }
}

impl PolicyHandler<RedbStorage> for Views {
    fn checks_explicit_addresses(&self) -> bool {
        true
    }

    fn check<'a>(&'a self, _: PolicyRequest<'a>, _: &'a RedbRead) -> PolicyFuture<'a> {
        let gate = self.policy.lock().take();
        Box::pin(async move {
            if let Some(gate) = gate {
                gate.pass().await;
            }
            Ok(Verdict::Allow)
        })
    }
}

impl IqHandler<GlobalChunkAllocator, RedbStorage> for Views {
    fn query<'a>(
        &'a self,
        _: IqRequest<'a, GlobalChunkAllocator>,
        read: &'a RedbRead,
        _: &'a mut Arena<GlobalChunkAllocator>,
    ) -> IqFuture<'a, GlobalChunkAllocator> {
        Box::pin(async move {
            let condition = StanzaErrorCondition::InternalServerError;
            let carol = account("carol@localhost").map_err(|_| condition)?;
            let found = read.account(&carol).await.map_err(|_| condition)?;
            self.exists.lock().push(found.is_some());
            Ok(IqReply::new(None, Effects::none()))
        })
    }
}

impl Routes {
    fn answer(
        &self,
        method: &'static str,
        request: &IqRequest<'_, GlobalChunkAllocator>,
    ) -> IqFuture<'static, GlobalChunkAllocator> {
        self.0.lock().push((method, request.received_at));
        Box::pin(async { Ok(IqReply::new(None, Effects::none())) })
    }
}

impl Extension<GlobalChunkAllocator, RedbStorage> for Routes {
    fn name(&self) -> &'static str {
        "routes"
    }

    fn register(
        self: Arc<Self>,
        _: &str,
        slots: &mut Slots<'_, GlobalChunkAllocator, RedbStorage>,
    ) -> Result<(), RegistrationError> {
        for scope in [IqScope::Account, IqScope::Server] {
            let route = |kind, name| IqRoute {
                scope,
                kind,
                namespace: NAMESPACE,
                name,
            };
            slots.iq(route(IqRequestType::Get, "read"), self.clone())?;
            slots.iq_query(route(IqRequestType::Set, "read"), self.clone())?;
            slots.iq(route(IqRequestType::Set, "write"), self.clone())?;
            slots.iq_query(route(IqRequestType::Set, "unanswered"), Arc::new(Silent))?;
        }
        Ok(())
    }
}

impl IqHandler<GlobalChunkAllocator, RedbStorage> for Routes {
    fn get<'a>(
        &'a self,
        request: IqRequest<'a, GlobalChunkAllocator>,
        _: &'a RedbRead,
        _: &'a mut Arena<GlobalChunkAllocator>,
    ) -> IqFuture<'a, GlobalChunkAllocator> {
        self.answer("get", &request)
    }

    fn set<'a>(
        &'a self,
        request: IqRequest<'a, GlobalChunkAllocator>,
        _: &'a mut RedbWrite,
        _: &'a dyn HostLookup,
        _: &'a mut Arena<GlobalChunkAllocator>,
    ) -> IqFuture<'a, GlobalChunkAllocator> {
        self.answer("set", &request)
    }

    fn query<'a>(
        &'a self,
        request: IqRequest<'a, GlobalChunkAllocator>,
        _: &'a RedbRead,
        _: &'a mut Arena<GlobalChunkAllocator>,
    ) -> IqFuture<'a, GlobalChunkAllocator> {
        self.answer("query", &request)
    }
}

async fn request(
    stage: &Stage<'_, GlobalChunkAllocator>,
    origin: &Origin<'_, GlobalChunkAllocator>,
    from: &str,
    to: &str,
    (kind, name): (IqType, &str),
) -> TestResult<Result<(), StanzaErrorCondition>> {
    let kind_name = if kind == IqType::Get { "get" } else { "set" };
    let xml = format!(
        "<iq from='{from}' to='{to}' type='{kind_name}' id='request'><{name} xmlns='{NAMESPACE}'/></iq>"
    );
    let parsed = parse(&xml, GlobalChunkAllocator).await?;
    let input = if origin.session().is_some() {
        let (request, mut arena) = parsed.into_parts();
        let sender = Jid::parse_in(from, &mut arena)?;
        IqInput::Owned {
            request,
            arena,
            sender,
        }
    } else {
        IqInput::Routed(RoutedStanza::from_parsed(parsed))
    };
    let destination = if to == "localhost" {
        Destination::Server
    } else {
        Destination::Account
    };
    let disposition = handle(stage, origin, input, destination, kind)
        .await
        .map_err(|_| "the IQ stage failed")?;
    let answer = match disposition {
        IqDisposition::Ordered(pending) => {
            let completion = pending
                .finished()
                .await
                .ok_or("the request was cancelled")?
                .map_err(|_| "the request failed")?;
            completion.answer
        }
        IqDisposition::Answer(answer) => answer,
        IqDisposition::PolicyRejected { condition, .. }
        | IqDisposition::Unavailable { condition, .. } => return Ok(Err(condition)),
        _ => return Err("unexpected disposition".into()),
    };
    Ok(answer.reply.map(|_| ()).map_err(|error| error.condition()))
}

#[test]
fn a_read_only_set_and_its_policy_share_one_view() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(5), async {
        let directory = tempfile::tempdir()?;
        let storage = RedbStorage::open(directory.path().join("lonewolf.dat"))?;
        let views = Arc::new(Views::default());
        let mut extensions = Extensions::default();
        extensions.register(views.clone())?;
        let router = Router::new(
            Hosts::new(&Config::default().hosts, None)?,
            LocalRouter::new(GlobalChunkAllocator),
        )
        .with_extensions(BTreeMap::from([(
            "localhost".into(),
            extensions.enable_host("localhost", ["views"])?,
        )]));
        let router_handle = router.handle();
        create_accounts(&storage, &[&account("bob@localhost")?]).await?;
        let work = WorkGroup::new().handle();
        let stage = Stage {
            router: &router_handle,
            storage: &storage,
            allocator: &GlobalChunkAllocator,
            work: &work,
        };
        let origin = Origin::Remote {
            local: "localhost",
            remote: "remote.test",
        };
        let (gate, reached, resume) = Gate::new();
        *views.policy.lock() = Some(gate);
        let query = (IqType::Set, "read");
        let from = "alice@remote.test/desk";
        let first = Box::pin(request(&stage, &origin, from, "bob@localhost", query));
        let Either::Right((Ok(()), first)) = select(first, reached).await else {
            return Err("the policy did not run".into());
        };
        create_accounts(&storage, &[&account("carol@localhost")?]).await?;
        resume.send(()).map_err(|()| "the request is gone")?;
        assert_eq!(first.await?, Ok(()));
        let second = request(&stage, &origin, from, "bob@localhost", query).await?;
        assert_eq!(second, Ok(()));
        assert_eq!(*views.exists.lock(), [false, true]);
        router.shutdown().await?;
        Ok(())
    }))?
}

#[test]
fn a_read_only_set_runs_from_a_snapshot_at_its_own_receipt_time() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(5), async {
        for names in [&["routes"][..], &["routes", BLOCKING]] {
            let directory = tempfile::tempdir()?;
            let storage = RedbStorage::open(directory.path().join("lonewolf.dat"))?;
            let routes = Arc::new(Routes::default());
            let mut extensions = Extensions::default();
            extensions.register(routes.clone())?;
            extensions.register(Arc::new(Blocking))?;
            let router = Router::new(
                Hosts::new(&Config::default().hosts, None)?,
                LocalRouter::new(GlobalChunkAllocator),
            )
            .with_extensions(BTreeMap::from([(
                "localhost".into(),
                extensions.enable_host("localhost", names.iter().copied())?,
            )]));
            let router_handle = router.handle();
            let (alice, bob) = (account("alice@localhost")?, account("bob@localhost")?);
            create_accounts(&storage, &[&alice, &bob]).await?;
            let session = router_handle
                .register(&alice, Some("desk"), NonZeroUsize::MIN)
                .await?;
            let work = WorkGroup::new().handle();
            let stage = Stage {
                router: &router_handle,
                storage: &storage,
                allocator: &GlobalChunkAllocator,
                work: &work,
            };
            let remote = Origin::Remote {
                local: "localhost",
                remote: "remote.test",
            };
            let origins = [
                (Origin::Session(&session), "alice@localhost/desk"),
                (remote, "carol@remote.test/desk"),
            ];
            let query = (IqType::Set, "read");
            let mut seconds = 0;
            for (origin, from) in &origins {
                for to in ["bob@localhost", "localhost"] {
                    for (kind, name, method) in [
                        (IqType::Set, "read", "query"),
                        (IqType::Get, "read", "get"),
                        (IqType::Set, "write", "set"),
                    ] {
                        seconds += 1;
                        let now = UNIX_EPOCH + Duration::from_secs(seconds);
                        let _clock = FrozenWall::at(now);
                        let writer = if method == "set" {
                            None
                        } else {
                            Some(storage.begin_write().await?)
                        };
                        let writes = write_count(&storage)?;
                        let reply = request(&stage, origin, from, to, (kind, name)).await?;
                        assert_eq!(reply, Ok(()), "{names:?} {from} {to} {method}");
                        assert_eq!(
                            write_count(&storage)? - writes,
                            u64::from(method == "set"),
                            "{names:?} {from} {to} {method}"
                        );
                        drop(writer);
                        assert_eq!(std::mem::take(&mut *routes.0.lock()), [(method, now)]);
                    }
                }
                let unanswered = (IqType::Set, "unanswered");
                let refused = request(&stage, origin, from, "localhost", unanswered).await?;
                assert_eq!(refused, Err(StanzaErrorCondition::ServiceUnavailable));
                let missing = request(&stage, origin, from, "nobody@localhost", query).await?;
                assert_eq!(missing, Err(StanzaErrorCondition::ServiceUnavailable));
                assert!(routes.0.lock().is_empty());
            }

            for (_, from) in &origins {
                let mut arena = Arena::try_new(Default::default())?;
                let blocked = Jid::parse_in(from, &mut arena)?;
                let blocked = [RosterJid::from(blocked.resolve(&arena)?)];
                let mut write = storage.begin_write().await?;
                write
                    .change_blocklist(&bob, BlockChange::Block(&blocked))
                    .await?;
                write.commit().await?;
            }
            for (origin, from) in &origins {
                let writes = write_count(&storage)?;
                let reply = request(&stage, origin, from, "bob@localhost", query).await?;
                if names.contains(&BLOCKING) {
                    assert_eq!(reply, Err(StanzaErrorCondition::ServiceUnavailable));
                    assert!(routes.0.lock().is_empty());
                } else {
                    assert_eq!(reply, Ok(()));
                    assert_eq!(std::mem::take(&mut *routes.0.lock()).len(), 1);
                }
                assert_eq!(write_count(&storage)?, writes);
            }
            drop(session);
            router.shutdown().await?;
        }
        Ok(())
    }))?
}
