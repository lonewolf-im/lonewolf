// SPDX-License-Identifier: Apache-2.0

use std::alloc::Layout;
use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use compio::runtime::Runtime;
use futures_channel::oneshot;
use futures_util::future::{Either, select};
use lonewolf_auth::scram::{
    SCRAM_POLICY_ITERATIONS, ScramCredentials, ScramSha1Verifier, ScramVerifier,
};
use lonewolf_extension::Effects;
use lonewolf_extension::delivery::HandlerError;
use lonewolf_extension::iq::{
    IqError, IqErrorPayload, IqHandler, IqRequest, IqRequestType, IqRoute, IqScope, Requester,
};
use lonewolf_extension::policy::{PolicyFuture, PolicyHandler, PolicyRequest, Verdict};
use lonewolf_extension::{Extension, Extensions, RegistrationError, Slots};
use lonewolf_storage::account::{AccountKey, AccountWrites, NewAccount};
use lonewolf_storage::vcard::{VCardQuota, VCardReads, VCardWrites};
use lonewolf_storage::{RedbRead, RedbStorage, RedbWrite, Storage, WriteTransaction};
use lonewolf_util::arena::{
    AllocationError, Arena, ArenaConfig, Chunk, ChunkAllocator, GlobalChunkAllocator,
};
use lonewolf_xmpp::jid::Jid;
use lonewolf_xmpp::stanza::{
    ApplicationCondition, Element, IqType, MessageType, RoutedStanza, STANZA_ERROR_NAMESPACE,
    Stanza, StanzaErrorCondition, StanzaErrorText, StanzaNamespace, StanzaType,
};
use parking_lot::Mutex as PlMutex;

use super::{Fixture, TestResult, account};
use crate::config::Config;
use crate::delivery::WorkGroup;
use crate::hosts::Hosts;
use crate::router::local::LocalRouter;
use crate::router::{Destination, Router};
use crate::stages::Stage;
use crate::stages::ingress::Origin;
use crate::stages::ingress::iq::{
    AnswerStanzas, IqAnswer, IqDisposition, IqInput, handle, handle_request, render_answer,
};
use crate::stages::iq::{error_reply_omitting_payload, result_reply};
use crate::test_allocator::ReservedBytes;

const FIRST_CARD: &str = "<vCard xmlns='vcard-temp'><FN>First</FN></vCard>";
const SECOND_CARD: &str = "<vCard xmlns='vcard-temp'><FN>Second</FN></vCard>";

#[derive(Default)]
struct AddressedIq {
    read: PlMutex<Option<Box<str>>>,
    set_calls: AtomicUsize,
}

impl Extension<GlobalChunkAllocator, RedbStorage> for AddressedIq {
    fn name(&self) -> &'static str {
        "addressed-iq"
    }

    fn register(
        self: Arc<Self>,
        _: &str,
        slots: &mut Slots<'_, GlobalChunkAllocator, RedbStorage>,
    ) -> Result<(), RegistrationError> {
        slots.policy(self.clone());
        for kind in [IqRequestType::Get, IqRequestType::Set] {
            slots.iq(
                IqRoute {
                    scope: IqScope::Account,
                    kind,
                    namespace: "urn:test:shared-iq",
                    name: "query",
                },
                self.clone(),
            )?;
        }
        Ok(())
    }
}

impl PolicyHandler<RedbStorage> for AddressedIq {
    fn checks_explicit_addresses(&self) -> bool {
        true
    }

    fn check<'a>(&'a self, request: PolicyRequest<'a>, read: &'a RedbRead) -> PolicyFuture<'a> {
        Box::pin(async move {
            let card = read
                .vcard(request.account)
                .await
                .map_err(|_| StanzaErrorCondition::InternalServerError)?;
            if card
                .as_ref()
                .is_some_and(|card| card.xml.as_ref() == SECOND_CARD)
            {
                Ok(Verdict::Reject {
                    condition: StanzaErrorCondition::ServiceUnavailable,
                    application: None,
                    text: None,
                })
            } else {
                Ok(Verdict::Allow)
            }
        })
    }
}

impl IqHandler<GlobalChunkAllocator, RedbStorage> for AddressedIq {
    fn get<'a>(
        &'a self,
        request: IqRequest<'a, GlobalChunkAllocator>,
        read: &'a RedbRead,
        _: &'a mut Arena<GlobalChunkAllocator>,
    ) -> lonewolf_extension::iq::IqFuture<'a, GlobalChunkAllocator> {
        Box::pin(async move {
            let owner = AccountKey::try_from(request.target)
                .map_err(|_| StanzaErrorCondition::InternalServerError)?;
            let card = read
                .vcard(&owner)
                .await
                .map_err(|_| StanzaErrorCondition::InternalServerError)?;
            *self.read.lock() = card.map(|card| card.xml);
            Ok(lonewolf_extension::iq::IqReply::new(None, Effects::none()))
        })
    }

    fn set<'a>(
        &'a self,
        _: IqRequest<'a, GlobalChunkAllocator>,
        _: &'a mut RedbWrite,
        _: &'a dyn lonewolf_extension::delivery::HostLookup,
        _: &'a mut Arena<GlobalChunkAllocator>,
    ) -> lonewolf_extension::iq::IqFuture<'a, GlobalChunkAllocator> {
        self.set_calls.fetch_add(1, Ordering::Relaxed);
        Box::pin(async { Ok(lonewolf_extension::iq::IqReply::new(None, Effects::none())) })
    }
}

#[derive(Default)]
struct OrdinaryCheck(PlMutex<Option<oneshot::Sender<()>>>);

impl Extension<GlobalChunkAllocator, RedbStorage> for OrdinaryCheck {
    fn name(&self) -> &'static str {
        "ordinary-check"
    }

    fn register(
        self: Arc<Self>,
        _: &str,
        slots: &mut Slots<'_, GlobalChunkAllocator, RedbStorage>,
    ) -> Result<(), RegistrationError> {
        slots.policy(self);
        Ok(())
    }
}

impl PolicyHandler<RedbStorage> for OrdinaryCheck {
    fn check<'a>(&'a self, _: PolicyRequest<'a>, _: &'a RedbRead) -> PolicyFuture<'a> {
        if let Some(ready) = self.0.lock().take() {
            let _ = ready.send(());
        }
        Box::pin(async { Ok(Verdict::Allow) })
    }
}

#[test]
fn addressed_iq_get_keeps_the_admitted_read_and_set_uses_the_writer_view() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(
        std::time::Duration::from_secs(5),
        async {
            let directory = tempfile::tempdir()?;
            let storage = RedbStorage::open(directory.path().join("state.redb"))?;
            let mut extensions = Extensions::default();
            let iq = Arc::new(AddressedIq::default());
            let ordinary = Arc::new(OrdinaryCheck::default());
            extensions.register(iq.clone())?;
            extensions.register(ordinary.clone())?;
            let router = Router::new(
                Hosts::new(&Config::default().hosts, None)?,
                LocalRouter::new(GlobalChunkAllocator),
            )
            .with_extensions(BTreeMap::from([(
                "localhost".into(),
                extensions.enable_host("localhost", ["addressed-iq", "ordinary-check"])?,
            )]));
            let handle_router = router.handle();
            let owner = account("bob@localhost")?;
            let mut write = storage.begin_write().await?;
            write
                .create_account(NewAccount {
                    key: owner.clone(),
                    credentials: ScramCredentials::new(ScramVerifier::Sha1(
                        ScramSha1Verifier::new(
                            [21; 16],
                            SCRAM_POLICY_ITERATIONS,
                            [22; 20],
                            [23; 20],
                        ),
                    )),
                })
                .await?;
            write
                .replace_vcard(&owner, FIRST_CARD, VCardQuota::default())
                .await?;
            write.commit().await?;
            let sender = handle_router
                .register(
                    &account("alice@localhost")?,
                    Some("desk"),
                    NonZeroUsize::MIN,
                )
                .await?;
            let work = WorkGroup::new().handle();
            let stage = Stage {
                router: &handle_router,
                storage: &storage,
                allocator: &GlobalChunkAllocator,
                work: &work,
            };
            let origin = Origin::Session(&sender);
            let ((), ahead) = handle_router
                .order()
                .fix(vec![owner.clone()], async { Ok::<_, HandlerError>(()) })
                .await
                .map_err(|_| "order test")?;
            let (request, arena, sender_jid) = request(
                GlobalChunkAllocator,
                "alice@localhost/desk",
                "bob@localhost",
                "",
            )?;
            let get = handle(
                &stage,
                &origin,
                IqInput::Owned {
                    request,
                    arena,
                    sender: sender_jid,
                },
                Destination::Account,
                IqType::Get,
            )
            .await
            .map_err(|_| "admitting GET")?;
            let IqDisposition::Ordered(get) = get else {
                return Err("missing GET turn".into());
            };
            assert!(iq.read.lock().is_none());
            let mut write = storage.begin_write().await?;
            write
                .replace_vcard(&owner, SECOND_CARD, VCardQuota::default())
                .await?;
            write.commit().await?;
            drop(ahead);
            get.finished()
                .await
                .ok_or("GET completion")?
                .map_err(|_| "GET worker")?;
            assert_eq!(iq.read.lock().as_deref(), Some(FIRST_CARD));

            let mut write = storage.begin_write().await?;
            write
                .replace_vcard(&owner, FIRST_CARD, VCardQuota::default())
                .await?;
            write.commit().await?;
            let mut write = storage.begin_write().await?;
            write
                .replace_vcard(&owner, SECOND_CARD, VCardQuota::default())
                .await?;
            let (ordinary_checked, ready) = oneshot::channel();
            *ordinary.0.lock() = Some(ordinary_checked);
            let (request, mut arena, sender_jid) = self::request(
                GlobalChunkAllocator,
                "alice@localhost/desk",
                "bob@localhost",
                "",
            )?;
            let request = request
                .derive_in(&mut arena)?
                .stanza_type(StanzaType::Iq(IqType::Set))
                .build()?;
            {
                let mut set = std::pin::pin!(handle(
                    &stage,
                    &origin,
                    IqInput::Owned {
                        request,
                        arena,
                        sender: sender_jid
                    },
                    Destination::Account,
                    IqType::Set
                ));
                match select(ready, set.as_mut()).await {
                    Either::Left((ready, _)) => ready?,
                    Either::Right(_) => {
                        return Err("SET finished while the preceding writer was active".into());
                    }
                }
                write.commit().await?;
                assert!(matches!(
                    set.await.map_err(|_| "admitting SET")?,
                    IqDisposition::PolicyRejected {
                        condition: StanzaErrorCondition::ServiceUnavailable,
                        application: None,
                        ..
                    }
                ));
            }
            assert_eq!(iq.set_calls.load(Ordering::Relaxed), 0);
            drop(sender);
            router.shutdown().await?;
            Ok(())
        },
    ))?
}

fn request<A: ChunkAllocator + Clone>(
    allocator: A,
    from: &str,
    to: &str,
    text: &str,
) -> TestResult<(Stanza, Arena<A>, Jid)> {
    let mut arena = Arena::try_new_in(Default::default(), allocator)?;
    let sender = Jid::parse_in(from, &mut arena)?;
    let target = Jid::parse_in(to, &mut arena)?;
    let payload = Element::builder_in("query", "urn:test:shared-iq", &mut arena)?
        .text(text)?
        .build()?;
    let stanza = Stanza::builder_in(
        StanzaType::Iq(IqType::Get),
        StanzaNamespace::Client,
        &mut arena,
    )
    .id(Some("request"))?
    .from(Some(sender))?
    .to(Some(target))?
    .child(payload)?
    .build()?;
    Ok((stanza, arena, sender))
}

#[test]
fn misaddressed_results_answer_internal_server_error_for_every_origin() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(false)?;
        let session = fixture
            .handle
            .register(
                &account("alice@localhost")?,
                Some("desk"),
                NonZeroUsize::MIN,
            )
            .await?;
        for origin in [
            Origin::Session(&session),
            Origin::Remote {
                local: "localhost",
                remote: "remote.test",
            },
            Origin::Service {
                domain: "service.test",
            },
        ] {
            let from = match origin {
                Origin::Session(_) => "alice@localhost/desk",
                Origin::Remote { .. } => "alice@remote.test/desk",
                Origin::Service { .. } => "service.test",
            };
            for to in ["bob@localhost", "localhost"] {
                let (request, arena, sender) = request(GlobalChunkAllocator, from, to, "")?;
                let mut response = Arena::try_new(Default::default())?;
                let other = Jid::parse_in("mallory@localhost", &mut response)?;
                let result = Stanza::builder_in(
                    StanzaType::Iq(IqType::Result),
                    StanzaNamespace::Client,
                    &mut response,
                )
                .id(Some("other"))?
                .to(Some(other))?
                .build()?;
                let answer = IqAnswer {
                    request,
                    arena,
                    sender: origin.session().map(|_| sender),
                    response,
                    reply: Ok(None),
                    results: vec![result],
                };
                let AnswerStanzas::One { stanza, arena } =
                    render_answer(&origin, &GlobalChunkAllocator, answer)
                        .map_err(|_| "render failed")?
                else {
                    return Err("misaddressed results escaped".into());
                };
                let view = stanza.resolve(&arena)?;
                assert_eq!(view.stanza_type(), StanzaType::Iq(IqType::Error));
                assert_eq!(view.from()?.ok_or("from")?.as_str(), to);
                assert_eq!(view.to()?.ok_or("to")?.as_str(), from);
                assert_eq!(view.id()?, Some("request"));
                assert!(
                    view.child("error", "jabber:client")?
                        .ok_or("error")?
                        .child("internal-server-error", STANZA_ERROR_NAMESPACE)?
                        .is_some()
                );
            }
        }
        drop(session);
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn a_reply_without_room_beside_its_content_answers_resource_constraint() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(false)?;
        let session = fixture
            .handle
            .register(
                &account("alice@localhost")?,
                Some("desk"),
                NonZeroUsize::MIN,
            )
            .await?;
        for (origin, from) in [
            (Origin::Session(&session), "alice@localhost/desk"),
            (
                Origin::Remote {
                    local: "localhost",
                    remote: "remote.test",
                },
                "alice@remote.test/desk",
            ),
            (
                Origin::Service {
                    domain: "service.test",
                },
                "service.test",
            ),
        ] {
            for (id_bytes, fits) in [(1_000, true), (3_000_000, false)] {
                for in_results in [false, true] {
                    let id = "i".repeat(id_bytes);
                    let (request, mut arena, sender) =
                        request(GlobalChunkAllocator, from, "bob@localhost", "")?;
                    let request = request.derive_in(&mut arena)?.id(Some(&id))?.build()?;
                    let mut response = Arena::try_new(Default::default())?;
                    let to = Jid::parse_in(from, &mut response)?;
                    let content =
                        Element::builder_in("content", "urn:test:shared-iq", &mut response)?
                            .text(&"c".repeat(6_000_000))?
                            .build()?;
                    let (payload, results) = if in_results {
                        let result = Stanza::builder_in(
                            StanzaType::Message(MessageType::Normal),
                            StanzaNamespace::Client,
                            &mut response,
                        )
                        .to(Some(to))?
                        .child(content)?
                        .build()?;
                        (None, vec![result])
                    } else {
                        (Some(content), Vec::new())
                    };
                    let answer = IqAnswer {
                        request,
                        arena,
                        sender: origin.session().map(|_| sender),
                        response,
                        reply: Ok(payload),
                        results,
                    };
                    let rendered = render_answer(&origin, &GlobalChunkAllocator, answer)
                        .map_err(|_| "render failed")?;
                    let (stanza, arena) = match rendered {
                        AnswerStanzas::Shared(stanzas) => {
                            assert!(fits && in_results);
                            assert_eq!(stanzas.len(), 2);
                            continue;
                        }
                        AnswerStanzas::One { stanza, arena } => (stanza, arena),
                    };
                    let view = stanza.resolve(&arena)?;
                    assert!(view.id()? == Some(&*id));
                    if fits {
                        assert!(!in_results);
                        assert_eq!(view.stanza_type(), StanzaType::Iq(IqType::Result));
                        continue;
                    }
                    assert_eq!(view.stanza_type(), StanzaType::Iq(IqType::Error));
                    let error = view.child("error", "jabber:client")?.ok_or("error")?;
                    assert_eq!(error.attribute("type", "")?, Some("cancel"));
                    assert!(
                        error
                            .child("resource-constraint", STANZA_ERROR_NAMESPACE)?
                            .is_some()
                    );
                }
            }
        }
        drop(session);
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[derive(Default)]
struct MissingRequester(PlMutex<Vec<Option<Requester>>>);

impl Extension<GlobalChunkAllocator, RedbStorage> for MissingRequester {
    fn name(&self) -> &'static str {
        "missing-requester"
    }
    fn register(
        self: Arc<Self>,
        _: &str,
        slots: &mut Slots<'_, GlobalChunkAllocator, RedbStorage>,
    ) -> Result<(), RegistrationError> {
        slots.iq(
            IqRoute {
                scope: IqScope::Account,
                kind: IqRequestType::Get,
                namespace: "urn:test:shared-iq",
                name: "query",
            },
            self,
        )
    }
}

impl IqHandler<GlobalChunkAllocator, RedbStorage> for MissingRequester {
    fn get<'a>(
        &'a self,
        _: IqRequest<'a, GlobalChunkAllocator>,
        _: &'a RedbRead,
        _: &'a mut Arena<GlobalChunkAllocator>,
    ) -> lonewolf_extension::iq::IqFuture<'a, GlobalChunkAllocator> {
        Box::pin(async {
            Err(lonewolf_xmpp::stanza::StanzaErrorCondition::InternalServerError.into())
        })
    }
    fn get_missing_account(
        &self,
        request: IqRequest<'_, GlobalChunkAllocator>,
        response: &mut Arena<GlobalChunkAllocator>,
    ) -> Result<Option<Element>, lonewolf_extension::iq::IqError> {
        self.0.lock().push(request.requester);
        Ok(Some(
            Element::builder_in("missing", "urn:test:shared-iq", response)
                .map_err(|_| {
                    HandlerError::from(
                        lonewolf_xmpp::stanza::StanzaErrorCondition::InternalServerError,
                    )
                })?
                .build()
                .map_err(|_| {
                    HandlerError::from(
                        lonewolf_xmpp::stanza::StanzaErrorCondition::InternalServerError,
                    )
                })?,
        ))
    }
}

#[test]
fn missing_account_requester_is_other_for_remote_senders() -> TestResult {
    Runtime::new()?.block_on(async {
        let directory = tempfile::tempdir()?;
        let storage = RedbStorage::open(directory.path().join("lonewolf.dat"))?;
        let handler = Arc::new(MissingRequester::default());
        let mut extensions = Extensions::default();
        extensions.register(handler.clone())?;
        let router = Router::new(
            Hosts::new(&Config::default().hosts, None)?,
            LocalRouter::new(GlobalChunkAllocator),
        )
        .with_extensions(BTreeMap::from([(
            "localhost".into(),
            extensions.enable_host("localhost", ["missing-requester"])?,
        )]));
        let handle = router.handle();
        let work = WorkGroup::new().handle();
        let stage = Stage {
            router: &handle,
            storage: &storage,
            allocator: &GlobalChunkAllocator,
            work: &work,
        };
        let origin = Origin::Remote {
            local: "localhost",
            remote: "remote.test",
        };
        let (request, arena, _) = request(
            GlobalChunkAllocator,
            "alice@remote.test/desk",
            "missing@localhost",
            "",
        )?;
        let disposition = handle_request(
            &stage,
            &origin,
            IqInput::Routed(RoutedStanza::from_parts(request, arena)),
            Destination::Account,
            IqRequestType::Get,
            Some(account("missing@localhost")?),
        )
        .await
        .map_err(|_| "prepare failed")?;
        let IqDisposition::Ordered(pending) = disposition else {
            return Err("missing ordered get".into());
        };
        let completed = pending
            .finished()
            .await
            .ok_or("cancelled get")?
            .map_err(|_| "get failed")?;
        assert!(completed.queued.is_empty());
        assert_eq!(*handler.0.lock(), [Some(Requester::Other)]);
        assert!(completed.answer.reply.is_ok());
        assert!(completed.answer.results.is_empty());
        let AnswerStanzas::One { stanza, arena } =
            render_answer(&origin, &GlobalChunkAllocator, completed.answer)
                .map_err(|_| "render failed")?
        else {
            return Err("unexpected results".into());
        };
        let view = stanza.resolve(&arena)?;
        assert_eq!(view.stanza_type(), StanzaType::Iq(IqType::Result));
        assert_eq!(view.to()?.ok_or("to")?.as_str(), "alice@remote.test/desk");
        assert!(view.child("missing", "urn:test:shared-iq")?.is_some());
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn routed_conversion_and_rendering_use_only_the_existing_sender_and_request_copy() -> TestResult {
    let allocator = Arc::new(ReservedBytes::default());
    let from = format!("{}@remote.test/desk", "a".repeat(700));
    let text = "x".repeat(2300);
    let (source, arena, _) = request(allocator.clone(), &from, "bob@localhost", &text)?;
    let routed = RoutedStanza::from_parts(source, arena);
    let mut oracle = Arena::try_new_in(ArenaConfig::default(), allocator.clone())?;
    let clone = routed.resolve()?.clone_in(&mut oracle)?;
    let stats = oracle.stats();
    assert_eq!(stats.chunk_count, 1);
    assert!(stats.used_bytes > 3000);
    assert!(stats.reserved_bytes - stats.used_bytes < from.len());
    for error_payload in [
        None,
        Some(IqErrorPayload::Include),
        Some(IqErrorPayload::Omit),
    ] {
        let before = allocator.allocations();
        let (request, arena, sender) = IqInput::Routed(routed.clone())
            .into_owned(&allocator)
            .map_err(|_| "conversion failed")?;
        assert_eq!(allocator.allocations() - before, 1);
        assert!(sender.is_none());
        assert_eq!(arena.stats(), stats);
        let mut expected = String::new();
        clone.resolve(&oracle)?.write_xml(&mut expected)?;
        let mut actual = String::new();
        request.resolve(&arena)?.write_xml(&mut actual)?;
        assert_eq!(actual, expected);
        let response = Arena::try_new_in(Default::default(), allocator.clone())?;
        let condition = lonewolf_xmpp::stanza::StanzaErrorCondition::Forbidden;
        let reply = match error_payload {
            None => Ok(None),
            Some(IqErrorPayload::Include) => Err(IqError::from(HandlerError::from(condition))),
            Some(IqErrorPayload::Omit) => Err(IqError::without_payload(condition.into())),
        };
        let origin: Origin<'_, Arc<ReservedBytes>> = Origin::Remote {
            local: "localhost",
            remote: "remote.test",
        };
        let answer = IqAnswer {
            request,
            arena,
            sender,
            response,
            reply,
            results: Vec::new(),
        };
        let before = allocator.allocations();
        let AnswerStanzas::One { stanza, arena } =
            render_answer(&origin, &allocator, answer).map_err(|_| "render failed")?
        else {
            return Err("unexpected results".into());
        };
        let shared_allocations = allocator.allocations() - before;
        if error_payload.is_none() {
            assert_eq!(shared_allocations, 0);
        }
        if error_payload == Some(IqErrorPayload::Omit) {
            assert_eq!(shared_allocations, 1);
        }
        let view = stanza.resolve(&arena)?;
        assert_eq!(view.to()?.ok_or("to")?.as_str(), from);
        assert_eq!(view.from()?.ok_or("from")?.as_str(), "bob@localhost");
        assert_eq!(
            view.stanza_type(),
            StanzaType::Iq(if error_payload.is_none() {
                IqType::Result
            } else {
                IqType::Error
            })
        );
        if error_payload == Some(IqErrorPayload::Include) {
            assert_eq!(
                view.child("query", "urn:test:shared-iq")?
                    .ok_or("included payload")?
                    .text()?,
                Some(text.as_str())
            );
        } else {
            assert!(view.child("query", "urn:test:shared-iq")?.is_none());
        }
        let mut actual = String::new();
        view.write_xml(&mut actual)?;

        let before = allocator.allocations();
        let view = routed.resolve()?;
        view.error_reply(&allocator, view.from()?, condition.into())?;
        let oracle_allocations = allocator.allocations() - before;

        let mut response = Arena::try_new_in(Default::default(), allocator.clone())?;
        let before = allocator.allocations();
        let mut original = Arena::try_new_in(Default::default(), allocator.clone())?;
        let request = routed.resolve()?.clone_in(&mut original)?;
        let (legacy, legacy_arena) = match error_payload {
            None => {
                let legacy = result_reply(
                    &request.resolve(&original)?,
                    routed.resolve()?.from()?.ok_or("sender")?,
                    None,
                    &mut response,
                )
                .map_err(|_| "baseline result failed")?;
                (legacy, response)
            }
            Some(IqErrorPayload::Include) => (
                request
                    .error_reply_in(&mut original, condition.into())?
                    .build()?,
                original,
            ),
            Some(IqErrorPayload::Omit) => {
                let mut envelope = Arena::try_new_in(Default::default(), allocator.clone())?;
                let view = request.resolve(&original)?;
                let legacy = error_reply_omitting_payload(
                    &view,
                    view.from()?.ok_or("sender")?,
                    condition.into(),
                    &mut envelope,
                )
                .map_err(|_| "baseline omit failed")?;
                (legacy, envelope)
            }
        };
        let legacy_allocations = allocator.allocations() - before;
        if error_payload == Some(IqErrorPayload::Include) {
            assert_eq!(shared_allocations, oracle_allocations);
        } else {
            assert_eq!(legacy_allocations, shared_allocations + 1);
        }
        let mut expected = String::new();
        legacy.resolve(&legacy_arena)?.write_xml(&mut expected)?;
        assert_eq!(actual, expected);
    }
    Ok(())
}

#[test]
fn rendered_answers_carry_the_application_condition_of_a_handler_error() -> TestResult {
    let error = HandlerError::Application {
        condition: lonewolf_xmpp::stanza::StanzaErrorCondition::NotAuthorized,
        application: &ApplicationCondition {
            name: "closed",
            namespace: "urn:test:errors",
            attribute: Some(("reason", "test")),
        },
        text: StanzaErrorText::Static("Not now."),
    };
    for error in [IqError::from(error), IqError::without_payload(error)] {
        let (request, arena, _) = request(
            GlobalChunkAllocator,
            "alice@remote.test/desk",
            "bob@localhost",
            "text",
        )?;
        let answer = IqAnswer {
            request,
            arena,
            sender: None,
            response: Arena::try_new(Default::default())?,
            reply: Err(error),
            results: Vec::new(),
        };
        let origin = Origin::Remote {
            local: "localhost",
            remote: "remote.test",
        };
        let AnswerStanzas::One { stanza, arena } =
            render_answer(&origin, &GlobalChunkAllocator, answer).map_err(|_| "render failed")?
        else {
            return Err("unexpected results".into());
        };
        let mut xml = String::new();
        stanza.resolve(&arena)?.write_xml(&mut xml)?;
        assert!(
            xml.contains(
                ">Not now.</text><closed xmlns=\"urn:test:errors\" reason=\"test\"/></error>"
            ),
            "{xml}"
        );
    }
    Ok(())
}

#[test]
fn owned_conversion_reuses_the_authenticated_sender_for_rendering() -> TestResult {
    Runtime::new()?.block_on(async {
        let allocator = Arc::new(ReservedBytes::default());
        let bare = format!("{}@localhost", "a".repeat(700));
        let authenticated = format!("{bare}/desk");
        let router = Router::new(
            Hosts::new(&Config::default().hosts, None)?,
            LocalRouter::new(allocator.clone()),
        );
        let session = router
            .handle()
            .register(&account(&bare)?, Some("desk"), NonZeroUsize::MIN)
            .await?;
        let (request, mut arena, _) = request(
            allocator.clone(),
            "mallory@localhost/forged",
            "bob@localhost",
            &"x".repeat(2300),
        )?;
        let sender = Jid::parse_in(&authenticated, &mut arena)?;
        let stats = arena.stats();
        assert_eq!(stats.chunk_count, 1);
        assert!(stats.used_bytes > 3000);
        assert!(stats.reserved_bytes - stats.used_bytes < authenticated.len());
        let before = allocator.allocations();
        let (request, arena, sender) = IqInput::Owned {
            request,
            arena,
            sender,
        }
        .into_owned(&allocator)
        .map_err(|_| "conversion failed")?;
        assert_eq!(allocator.allocations(), before);
        assert_eq!(arena.stats(), stats);
        assert!(sender.is_some());
        let response = Arena::try_new_in(Default::default(), allocator.clone())?;
        let origin = Origin::Session(&session);
        let answer = IqAnswer {
            request,
            arena,
            sender,
            response,
            reply: Ok(None),
            results: Vec::new(),
        };
        let before = allocator.allocations();
        let AnswerStanzas::One { stanza, arena } =
            render_answer(&origin, &allocator, answer).map_err(|_| "render failed")?
        else {
            return Err("unexpected results".into());
        };
        assert_eq!(allocator.allocations(), before);
        assert_eq!(
            stanza.resolve(&arena)?.to()?.ok_or("to")?.as_str(),
            authenticated
        );
        assert_eq!(
            stanza.resolve(&arena)?.from()?.ok_or("from")?.as_str(),
            "bob@localhost"
        );
        drop(session);
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn only_remote_origin_classifies_invalid_result_handles_as_misaddressed() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(false)?;
        let session = fixture
            .handle
            .register(
                &account("alice@localhost")?,
                Some("desk"),
                NonZeroUsize::MIN,
            )
            .await?;
        for origin in [
            Origin::Session(&session),
            Origin::Remote {
                local: "localhost",
                remote: "remote.test",
            },
            Origin::Service {
                domain: "service.test",
            },
        ] {
            let (request, arena, sender) = request(
                GlobalChunkAllocator,
                "alice@remote.test/desk",
                "localhost",
                "",
            )?;
            let mut foreign = Arena::try_new(Default::default())?;
            let to = Jid::parse_in("alice@remote.test/desk", &mut foreign)?;
            let result = Stanza::builder_in(
                StanzaType::Iq(IqType::Result),
                StanzaNamespace::Client,
                &mut foreign,
            )
            .id(Some("result"))?
            .to(Some(to))?
            .build()?;
            let answer = IqAnswer {
                request,
                arena,
                sender: origin.session().map(|_| sender),
                response: Arena::try_new(Default::default())?,
                reply: Ok(None),
                results: vec![result],
            };
            let rendered = render_answer(&origin, &GlobalChunkAllocator, answer);
            if matches!(origin, Origin::Remote { .. }) {
                assert!(matches!(rendered, Ok(AnswerStanzas::One { .. })));
            } else {
                assert!(rendered.is_err());
            }
        }
        drop(session);
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn missing_remote_handler_keeps_routed_request_without_an_arena_allocation() -> TestResult {
    Runtime::new()?.block_on(async {
        let directory = tempfile::tempdir()?;
        let storage = RedbStorage::open(directory.path().join("lonewolf.dat"))?;
        let allocator = Arc::new(ReservedBytes::default());
        let router = Router::new(
            Hosts::new(&Config::default().hosts, None)?,
            LocalRouter::new(allocator.clone()),
        )
        .with_extensions(BTreeMap::from([("localhost".into(), Default::default())]));
        let handle = router.handle();
        let work = WorkGroup::new().handle();
        let stage = Stage {
            router: &handle,
            storage: &storage,
            allocator: &allocator,
            work: &work,
        };
        let origin = Origin::Remote {
            local: "localhost",
            remote: "remote.test",
        };
        let (request, arena, _) = request(
            allocator.clone(),
            "alice@remote.test/desk",
            "bob@localhost",
            "",
        )?;
        let input = IqInput::Routed(RoutedStanza::from_parts(request, arena));
        let target = account("bob@localhost")?;
        let before = allocator.allocations();
        let disposition = handle_request(
            &stage,
            &origin,
            input,
            Destination::Account,
            IqRequestType::Get,
            Some(target),
        )
        .await
        .map_err(|_| "lookup failed")?;
        assert_eq!(allocator.allocations(), before);
        let IqDisposition::Unavailable {
            input: IqInput::Routed(stanza),
            response,
            condition,
            ..
        } = disposition
        else {
            return Err("unexpected disposition".into());
        };
        assert!(response.is_none());
        assert_eq!(
            condition,
            lonewolf_xmpp::stanza::StanzaErrorCondition::ServiceUnavailable
        );
        assert_eq!(
            stanza.resolve()?.from()?.ok_or("from")?.as_str(),
            "alice@remote.test/desk"
        );
        assert_eq!(
            stanza.resolve()?.to()?.ok_or("to")?.as_str(),
            "bob@localhost"
        );
        router.shutdown().await?;
        Ok(())
    })
}

#[derive(Default)]
struct EarlyErrorAllocator {
    calls: AtomicUsize,
    live: AtomicUsize,
    fail_at: AtomicUsize,
}

// Accepted blocks retain the global allocator's layout and ownership contract.
unsafe impl ChunkAllocator for EarlyErrorAllocator {
    fn allocate(&self, layout: Layout) -> Result<Chunk, AllocationError> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        if call == self.fail_at.load(Ordering::SeqCst) {
            return Err(AllocationError::Exhausted);
        }
        let chunk = GlobalChunkAllocator.allocate(layout)?;
        self.live.fetch_add(1, Ordering::SeqCst);
        Ok(chunk)
    }
    unsafe fn deallocate(&self, chunk: Chunk) {
        unsafe { GlobalChunkAllocator.deallocate(chunk) };
        self.live.fetch_sub(1, Ordering::SeqCst);
    }
}

#[test]
fn early_routed_rejection_uses_one_reply_arena_and_exact_xml() -> TestResult {
    use crate::stages::ingress::iq::render_routed_omitted_error;
    let allocator = Arc::new(EarlyErrorAllocator::default());
    let (request, arena, _) = request(
        allocator.clone(),
        "alice@remote.test/desk",
        "bob@localhost",
        "private-payload",
    )?;
    let source = RoutedStanza::from_parts(request, arena);
    let before = allocator.calls.load(Ordering::SeqCst);
    let stanza = render_routed_omitted_error(
        &allocator,
        &source,
        lonewolf_xmpp::stanza::StanzaError::described(
            lonewolf_xmpp::stanza::StanzaErrorCondition::Forbidden,
            None,
            lonewolf_xmpp::stanza::StanzaErrorText::Static("This operation requires an omitted destination or your authenticated bare JID without a resource."),
        ),
    ).map_err(|_| "early reply failed")?;
    assert_eq!(allocator.calls.load(Ordering::SeqCst) - before, 1);
    assert_eq!(allocator.live.load(Ordering::SeqCst), 2);
    let mut xml = String::new();
    stanza.resolve()?.write_xml(&mut xml)?;
    assert_eq!(
        xml,
        r#"<iq xmlns="jabber:client" from="bob@localhost" to="alice@remote.test/desk" id="request" type="error"><error type="auth"><forbidden xmlns="urn:ietf:params:xml:ns:xmpp-stanzas"/><text xmlns="urn:ietf:params:xml:ns:xmpp-stanzas" xml:lang="en">This operation requires an omitted destination or your authenticated bare JID without a resource.</text></error></iq>"#
    );
    assert_eq!(
        source.resolve()?.to()?.ok_or("source to")?.as_str(),
        "bob@localhost"
    );
    drop(stanza);
    assert_eq!(allocator.live.load(Ordering::SeqCst), 1);
    drop(source);
    assert_eq!(allocator.live.load(Ordering::SeqCst), 0);
    Ok(())
}

#[test]
fn early_routed_rejection_allocation_failure_releases_only_the_reply_arena() -> TestResult {
    use crate::stages::ingress::iq::render_routed_omitted_error;
    let failed_allocation = 1;
    let allocator = Arc::new(EarlyErrorAllocator::default());
    let (request, arena, _) = request(
        allocator.clone(),
        "alice@remote.test/desk",
        "bob@localhost",
        "private-payload",
    )?;
    let source = RoutedStanza::from_parts(request, arena);
    let before = allocator.calls.load(Ordering::SeqCst);
    allocator
        .fail_at
        .store(before + failed_allocation, Ordering::SeqCst);
    let result = render_routed_omitted_error(
        &allocator,
        &source,
        lonewolf_xmpp::stanza::StanzaErrorCondition::Forbidden.into(),
    );
    assert!(result.is_err());
    assert_eq!(
        allocator.calls.load(Ordering::SeqCst) - before,
        failed_allocation
    );
    assert_eq!(allocator.live.load(Ordering::SeqCst), 1);
    assert_eq!(source.resolve()?.id()?, Some("request"));
    drop(source);
    assert_eq!(allocator.live.load(Ordering::SeqCst), 0);
    Ok(())
}

#[derive(Clone, Debug, PartialEq)]
struct BorrowedPolicyCall {
    account: String,
    address: usize,
    direction: lonewolf_extension::policy::Direction,
    peer: String,
}

struct ForwardingPolicy {
    verdict: lonewolf_extension::policy::Verdict,
    calls: PlMutex<Vec<BorrowedPolicyCall>>,
}

impl<A: ChunkAllocator + Clone + 'static> Extension<A, RedbStorage> for ForwardingPolicy {
    fn name(&self) -> &'static str {
        "forwarding-policy"
    }

    fn register(
        self: Arc<Self>,
        _: &str,
        slots: &mut Slots<'_, A, RedbStorage>,
    ) -> Result<(), RegistrationError> {
        slots.policy(self.clone());
        slots.presence(
            lonewolf_extension::presence::PresenceRequestType::Available,
            self,
        )
    }
}

impl lonewolf_extension::policy::PolicyHandler<RedbStorage> for ForwardingPolicy {
    fn check<'a>(
        &'a self,
        request: lonewolf_extension::policy::PolicyRequest<'a>,
        _: &'a RedbRead,
    ) -> lonewolf_extension::policy::PolicyFuture<'a> {
        Box::pin(async move {
            self.calls.lock().push(BorrowedPolicyCall {
                account: request.account.as_str().into(),
                address: std::ptr::from_ref(request.account) as usize,
                direction: request.direction,
                peer: request.peer.as_str().into(),
            });
            Ok(
                if request.direction == lonewolf_extension::policy::Direction::Outbound {
                    lonewolf_extension::policy::Verdict::Allow
                } else {
                    self.verdict
                },
            )
        })
    }
}

impl<A: ChunkAllocator> lonewolf_extension::presence::PresenceHandler<A, RedbStorage>
    for ForwardingPolicy
{
    fn visibility<'a>(
        &'a self,
        _: &'a lonewolf_storage::account::AccountKey,
        _: lonewolf_xmpp::jid::JidRef<'a>,
        _: &'a RedbRead,
    ) -> lonewolf_extension::presence::PresenceFuture<'a, bool> {
        Box::pin(async { Ok(true) })
    }
}

#[test]
fn remote_origin_forwards_full_jid_iq_without_an_extra_arena() -> TestResult {
    Runtime::new()?.block_on(async {
        let directory = tempfile::tempdir()?;
        let storage = RedbStorage::open(directory.path().join("lonewolf.dat"))?;
        let allocator = Arc::new(ReservedBytes::default());
        let policy = Arc::new(ForwardingPolicy {
            verdict: lonewolf_extension::policy::Verdict::Allow,
            calls: PlMutex::default(),
        });
        let mut extensions = Extensions::default();
        extensions.register(policy.clone())?;
        let router = Router::new(
            Hosts::new(&Config::default().hosts, None)?,
            LocalRouter::new(allocator.clone()),
        )
        .with_extensions(BTreeMap::from([(
            "localhost".into(),
            extensions.enable_host("localhost", ["forwarding-policy"])?,
        )]));
        let handle = router.handle();
        let phone = handle
            .register(&account("bob@localhost")?, Some("phone"), NonZeroUsize::MIN)
            .await?;
        let work = WorkGroup::new();
        let worker = work.handle();
        let stage = Stage {
            router: &handle,
            storage: &storage,
            allocator: &allocator,
            work: &worker,
        };
        let (stanza, arena, _) = request(
            allocator.clone(),
            "alice@remote.test/desk",
            "bob@localhost/phone",
            "payload",
        )?;
        let routed = RoutedStanza::from_parts(stanza, arena);
        let mut expected = String::new();
        routed.resolve()?.write_xml(&mut expected)?;
        let before = allocator.allocations();
        let disposition = super::super::iq::handle(
            &stage,
            &Origin::Remote {
                local: "localhost",
                remote: "remote.test",
            },
            IqInput::Routed(routed),
            Destination::Resource,
            IqType::Get,
        )
        .await
        .map_err(|_| "forward failed")?;
        assert!(matches!(disposition, IqDisposition::Done));
        assert_eq!(allocator.allocations(), before);
        let delivered = phone.recv().await.ok_or("forwarded request")?;
        let mut actual = String::new();
        delivered.stanza.resolve()?.write_xml(&mut actual)?;
        assert_eq!(actual, expected);
        assert_eq!(policy.calls.lock().len(), 1);
        drop((delivered, phone));
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn owned_policy_rejection_borrows_authenticated_sender_and_preserves_request_arena() -> TestResult {
    Runtime::new()?.block_on(async {
        use lonewolf_extension::policy::{Direction, Verdict};
        use lonewolf_xmpp::stanza::StanzaErrorCondition;
        let directory = tempfile::tempdir()?;
        let storage = RedbStorage::open(directory.path().join("lonewolf.dat"))?;
        let allocator = Arc::new(ReservedBytes::default());
        let policy = Arc::new(ForwardingPolicy {
            verdict: Verdict::Reject {
                condition: StanzaErrorCondition::ServiceUnavailable,
                application: None,
                text: None,
            },
            calls: PlMutex::default(),
        });
        let mut extensions = Extensions::default();
        extensions.register(policy.clone())?;
        let router = Router::new(
            Hosts::new(&Config::default().hosts, None)?,
            LocalRouter::new(allocator.clone()),
        )
        .with_extensions(BTreeMap::from([(
            "localhost".into(),
            extensions.enable_host("localhost", ["forwarding-policy"])?,
        )]));
        let handle = router.handle();
        let session = handle
            .register(
                &account("alice@localhost")?,
                Some("desk"),
                NonZeroUsize::MIN,
            )
            .await?;
        let work = WorkGroup::new();
        let worker = work.handle();
        let stage = Stage {
            router: &handle,
            storage: &storage,
            allocator: &allocator,
            work: &worker,
        };
        for raw_from in [Some("mallory@remote.test/spoof"), None] {
            for (target, destination) in [
                ("bob@localhost", Destination::Account),
                ("bob@localhost/phone", Destination::Resource),
            ] {
                policy.calls.lock().clear();
                let (stanza, mut arena, _) =
                    request(allocator.clone(), "alice@localhost/desk", target, "payload")?;
                let sender = Jid::parse_in("alice@localhost/desk", &mut arena)?;
                let raw = raw_from
                    .map(|from| Jid::parse_in(from, &mut arena))
                    .transpose()?;
                let stanza = stanza.derive_in(&mut arena)?.from(raw)?.build()?;
                let used = arena.stats().used_bytes;
                let before = allocator.allocations();
                let disposition = super::super::iq::handle(
                    &stage,
                    &Origin::Session(&session),
                    IqInput::Owned {
                        request: stanza,
                        arena,
                        sender,
                    },
                    destination,
                    IqType::Get,
                )
                .await
                .map_err(|_| "policy failed")?;
                let IqDisposition::PolicyRejected { input, .. } = disposition else {
                    return Err("rejection lost".into());
                };
                assert_eq!(allocator.allocations(), before);
                match (destination, input) {
                    (Destination::Account, IqInput::Owned { request, arena, .. }) => {
                        assert_eq!(arena.stats().used_bytes, used);
                        assert_eq!(
                            request.resolve(&arena)?.from()?.map(|from| from.as_str()),
                            raw_from
                        );
                    }
                    (Destination::Resource, IqInput::Routed(stanza)) => assert_eq!(
                        stanza.resolve()?.from()?.map(|from| from.as_str()),
                        Some("alice@localhost/desk")
                    ),
                    _ => return Err("unexpected form of a rejected request".into()),
                }
                let calls = policy.calls.lock();
                assert_eq!(calls.len(), 2);
                assert_eq!(calls[0].account, "alice@localhost");
                assert_eq!(calls[0].direction, Direction::Outbound);
                assert_eq!(calls[0].peer, target);
                assert_eq!(calls[1].account, "bob@localhost");
                assert_eq!(calls[1].direction, Direction::Inbound);
                assert_eq!(calls[1].peer, "alice@localhost/desk");
            }
        }
        policy.calls.lock().clear();
        let (stanza, mut arena, sender) = request(
            allocator.clone(),
            "alice@localhost/desk",
            "alice@localhost",
            "",
        )?;
        let stanza = stanza
            .derive_in(&mut arena)?
            .to(None)?
            .from(None)?
            .build()?;
        let disposition = super::super::iq::handle(
            &stage,
            &Origin::Session(&session),
            IqInput::Owned {
                request: stanza,
                arena,
                sender,
            },
            Destination::Account,
            IqType::Get,
        )
        .await
        .map_err(|_| "own account failed")?;
        assert!(matches!(disposition, IqDisposition::Unavailable { .. }));
        assert!(policy.calls.lock().is_empty());
        drop(session);
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn borrowed_policy_checks_reuse_target_key_and_authenticated_inbound_peer() -> TestResult {
    Runtime::new()?.block_on(async {
        use lonewolf_extension::policy::Direction;
        let directory = tempfile::tempdir()?;
        let storage = RedbStorage::open(directory.path().join("lonewolf.dat"))?;
        let policy = Arc::new(ForwardingPolicy {
            verdict: lonewolf_extension::policy::Verdict::Allow,
            calls: PlMutex::default(),
        });
        let mut extensions = Extensions::default();
        extensions.register(policy.clone())?;
        let router = Router::new(
            Hosts::new(&Config::default().hosts, None)?,
            LocalRouter::new(GlobalChunkAllocator),
        )
        .with_extensions(BTreeMap::from([(
            "localhost".into(),
            extensions.enable_host("localhost", ["forwarding-policy"])?,
        )]));
        let handle = router.handle();
        let source = account("alice@localhost")?;
        let target = account("bob@localhost")?;
        let (stanza, mut arena, sender) = request(
            GlobalChunkAllocator,
            "alice@localhost/desk",
            "bob@localhost/phone",
            "",
        )?;
        let spoof = Jid::parse_in("mallory@remote.test/spoof", &mut arena)?;
        let stanza = stanza.derive_in(&mut arena)?.from(Some(spoof))?.build()?;
        let verdict = super::super::checks::check_from(
            &handle,
            &storage,
            Some(&source),
            Some(&target),
            &stanza.resolve(&arena)?,
            Some(sender.resolve(&arena)?),
            super::super::checks::Snapshot::Fresh,
        )
        .await
        .map_err(|_| "check failed")?;
        assert_eq!(verdict, lonewolf_extension::policy::Verdict::Allow);
        {
            let calls = policy.calls.lock();
            assert_eq!(calls.len(), 2);
            assert_eq!(calls[0].direction, Direction::Outbound);
            assert_eq!(calls[1].direction, Direction::Inbound);
            assert_eq!(calls[1].peer, "alice@localhost/desk");
            assert_eq!(calls[0].address, std::ptr::from_ref(&source) as usize);
            assert_eq!(calls[1].address, std::ptr::from_ref(&target) as usize);
        }
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn unsupported_remote_iq_responses_are_silent() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(false)?;
        for destination in [
            Destination::Remote,
            Destination::Service,
            Destination::ServerResource,
        ] {
            for kind in [IqType::Result, IqType::Error] {
                let (stanza, mut arena, sender) = request(
                    GlobalChunkAllocator,
                    "alice@remote.test/desk",
                    "localhost/unsupported",
                    "",
                )?;
                let stanza = if kind == IqType::Error {
                    let target = Jid::parse_in("localhost/unsupported", &mut arena)?;
                    let condition = lonewolf_xmpp::stanza::StanzaErrorCondition::ServiceUnavailable;
                    stanza
                        .error_reply_in(&mut arena, condition.into())?
                        .from(Some(sender))?
                        .to(Some(target))?
                        .build()?
                } else {
                    stanza
                        .derive_in(&mut arena)?
                        .stanza_type(StanzaType::Iq(kind))
                        .build()?
                };
                let disposition = super::super::iq::handle(
                    &fixture.stage(),
                    &Origin::Remote {
                        local: "localhost",
                        remote: "remote.test",
                    },
                    IqInput::Routed(RoutedStanza::from_parts(stanza, arena)),
                    destination,
                    kind,
                )
                .await
                .map_err(|_| "response failed")?;
                assert!(matches!(disposition, IqDisposition::Done));
            }
        }
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn remote_iq_destinations_reject_remote_origins_but_service_origins_get_federation_errors()
-> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(false)?;
        for origin in [
            Origin::Remote {
                local: "localhost",
                remote: "muc.localhost",
            },
            Origin::Service {
                domain: "muc.localhost",
            },
        ] {
            let (stanza, arena, _) = request(
                GlobalChunkAllocator,
                "room@muc.localhost",
                "user@remote.example",
                "payload",
            )?;
            let disposition = super::super::iq::handle(
                &fixture.stage(),
                &origin,
                IqInput::Routed(RoutedStanza::from_parts(stanza, arena)),
                Destination::Remote,
                IqType::Get,
            )
            .await;
            if matches!(origin, Origin::Remote { .. }) {
                assert!(disposition.is_err());
            } else {
                let IqDisposition::Unavailable {
                    condition,
                    input: IqInput::Routed(input),
                    ..
                } = disposition.map_err(|_| "service IQ must return an unavailable disposition")?
                else {
                    return Err("service IQ did not preserve the unavailable request".into());
                };
                assert_eq!(
                    condition,
                    lonewolf_xmpp::stanza::StanzaErrorCondition::RemoteServerNotFound
                );
                assert_eq!(
                    input.resolve()?.from()?.ok_or("missing sender")?.as_str(),
                    "room@muc.localhost"
                );
                assert_eq!(
                    input.resolve()?.to()?.ok_or("missing target")?.as_str(),
                    "user@remote.example"
                );
            }
        }
        fixture.router.shutdown().await?;
        Ok(())
    })
}

fn assert_reply_copies_only_serialized_parts(
    reply: impl Fn(
        &Arc<ReservedBytes>,
        &RoutedStanza<Arc<ReservedBytes>>,
    ) -> TestResult<RoutedStanza<Arc<ReservedBytes>>>,
) -> TestResult {
    Runtime::new()?.block_on(
        crate::retention_fixtures::assert_copies_only_serialized_parts(
            |padding| format!("<iq type='get' id='request' from='alice@remote.test/desk' to='bob@localhost'{padding}><query xmlns='urn:test:shared-iq'>payload</query></iq>"),
            "payload",
            reply,
        ),
    )
}

#[test]
fn rejection_reply_copies_only_serialized_parts() -> TestResult {
    assert_reply_copies_only_serialized_parts(|allocator, source| {
        crate::stages::ingress::rejection_reply(
            allocator,
            source,
            StanzaErrorCondition::Forbidden,
            None,
            StanzaErrorCondition::Forbidden.default_text(),
        )
        .map_err(|_| "rejection failed".into())
    })
}

fn assert_reply_leaves_out_an_oversized_payload(
    error: &str,
    reply: impl Fn(
        &RoutedStanza<GlobalChunkAllocator>,
    ) -> TestResult<RoutedStanza<GlobalChunkAllocator>>,
) -> TestResult {
    Runtime::new()?.block_on(
        crate::retention_fixtures::assert_leaves_out_an_oversized_payload(
            |text| format!("<iq type='get' id='request' from='alice@remote.test/desk' to='bob@localhost' xml:lang='es'><query xmlns='urn:test:shared-iq'>{text}</query></iq>"),
            &format!("<iq xmlns=\"jabber:client\" from=\"bob@localhost\" to=\"alice@remote.test/desk\" id=\"request\" type=\"error\" xml:lang=\"es\">{error}</iq>"),
            reply,
        ),
    )
}

#[test]
fn rejection_reply_leaves_out_an_oversized_payload() -> TestResult {
    assert_reply_leaves_out_an_oversized_payload(
        "<error type=\"auth\"><forbidden xmlns=\"urn:ietf:params:xml:ns:xmpp-stanzas\"/><text xmlns=\"urn:ietf:params:xml:ns:xmpp-stanzas\" xml:lang=\"en\">Not now.</text><closed xmlns=\"urn:test:errors\"/></error>",
        |source| {
            crate::stages::ingress::rejection_reply(
                &GlobalChunkAllocator,
                source,
                StanzaErrorCondition::Forbidden,
                Some(ApplicationCondition {
                    name: "closed",
                    namespace: "urn:test:errors",
                    attribute: None,
                }),
                StanzaErrorText::Static("Not now."),
            )
            .map_err(|_| "rejection failed".into())
        },
    )
}

#[test]
fn outbound_blocked_reply_leaves_out_an_oversized_payload() -> TestResult {
    assert_reply_leaves_out_an_oversized_payload(
        "<error type=\"cancel\"><not-acceptable xmlns=\"urn:ietf:params:xml:ns:xmpp-stanzas\"/><text xmlns=\"urn:ietf:params:xml:ns:xmpp-stanzas\" xml:lang=\"en\">You have blocked communication with this address.</text><blocked xmlns=\"urn:xmpp:blocking:errors\"/></error>",
        |source| {
            crate::stages::ingress::outbound_blocked_reply(&GlobalChunkAllocator, source)
                .map_err(|_| "blocked reply failed".into())
        },
    )
}

#[test]
fn rejection_reply_asks_for_a_wipe_only_when_its_source_does() -> TestResult {
    for wipe in [false, true] {
        let (request, arena, _) = request(
            GlobalChunkAllocator,
            "alice@localhost/desk",
            "room@conference.localhost",
            "fog-and-filthy-air",
        )?;
        let source = RoutedStanza::from_parts(request, arena);
        if wipe {
            source.wipe_on_release();
        }
        let reply = crate::stages::ingress::rejection_reply(
            &GlobalChunkAllocator,
            &source,
            StanzaErrorCondition::BadRequest,
            None,
            StanzaErrorCondition::BadRequest.default_text(),
        )
        .map_err(|_| "rejection failed")?;
        let mut xml = String::new();
        reply.resolve()?.write_xml(&mut xml)?;
        assert!(xml.contains("fog-and-filthy-air"), "{xml}");
        assert_eq!(reply.wipes_on_release(), wipe);
    }
    Ok(())
}

#[test]
fn outbound_blocked_reply_copies_only_serialized_parts() -> TestResult {
    assert_reply_copies_only_serialized_parts(|allocator, source| {
        crate::stages::ingress::outbound_blocked_reply(allocator, source)
            .map_err(|_| "blocked reply failed".into())
    })
}

#[test]
fn outbound_blocked_replies_have_equal_wire_output_in_place_and_copied() -> TestResult {
    let (request, arena, _) = request(
        GlobalChunkAllocator,
        "alice@localhost/desk",
        "bob@remote.test",
        "payload",
    )?;
    let routed = RoutedStanza::from_parts(request, arena);
    let mut scratch = Arena::try_new(ArenaConfig::default())?;
    let clone = routed.resolve()?.clone_in(&mut scratch)?;
    let to = routed
        .resolve()?
        .from()?
        .ok_or("from")?
        .clone_in(&mut scratch)?;
    let (in_place, scratch) = clone.into_error_reply(
        scratch,
        &GlobalChunkAllocator,
        Some(to),
        crate::stages::ingress::OUTBOUND_BLOCKED,
    )?;
    let mut expected = String::new();
    in_place.resolve(&scratch)?.write_xml(&mut expected)?;
    let copied = crate::stages::ingress::outbound_blocked_reply(&GlobalChunkAllocator, &routed)
        .map_err(|_| "blocked reply failed")?;
    let mut actual = String::new();
    copied.resolve()?.write_xml(&mut actual)?;
    assert_eq!(actual, expected);
    Ok(())
}

fn routed_handler_error_reply<A: ChunkAllocator + Clone>(
    allocator: &A,
    request: Stanza,
    arena: Arena<A>,
) -> TestResult<RoutedStanza<A>> {
    let condition = StanzaErrorCondition::Forbidden;
    let answer = IqAnswer {
        request,
        arena,
        sender: None,
        response: Arena::try_new_in(Default::default(), allocator.clone())?,
        reply: Err(IqError::from(HandlerError::from(condition))),
        results: Vec::new(),
    };
    let origin: Origin<'_, A> = Origin::Remote {
        local: "localhost",
        remote: "remote.test",
    };
    let AnswerStanzas::One { stanza, arena } =
        render_answer(&origin, allocator, answer).map_err(|_| "render failed")?
    else {
        return Err("unexpected results".into());
    };
    Ok(RoutedStanza::from_parts(stanza, arena))
}

#[test]
fn routed_handler_error_reply_copies_only_serialized_parts() -> TestResult {
    assert_reply_copies_only_serialized_parts(|allocator, source| {
        let (request, arena, _) = IqInput::Routed(source.clone())
            .into_owned(allocator)
            .map_err(|_| "conversion failed")?;
        routed_handler_error_reply(allocator, request, arena)
    })
}

#[test]
fn routed_handler_error_reply_leaves_out_an_oversized_payload() -> TestResult {
    assert_reply_leaves_out_an_oversized_payload(
        "<error type=\"auth\"><forbidden xmlns=\"urn:ietf:params:xml:ns:xmpp-stanzas\"/><text xmlns=\"urn:ietf:params:xml:ns:xmpp-stanzas\" xml:lang=\"en\">You do not have permission to perform this operation.</text></error>",
        |source| {
            let mut arena = Arena::try_new(ArenaConfig {
                max_reserved_bytes: NonZeroUsize::new(2 * source.reserved_bytes())
                    .ok_or("limit")?,
                ..ArenaConfig::default()
            })?;
            let request = source.resolve()?.clone_in(&mut arena)?;
            if source.wipes_on_release() {
                arena.wipe_on_release();
            }
            routed_handler_error_reply(&GlobalChunkAllocator, request, arena)
        },
    )
}
