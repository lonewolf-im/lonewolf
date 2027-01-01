// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
use std::time::SystemTime;

use lonewolf_extension::Effects;
use lonewolf_extension::delivery::{Failure, FailureKind};
use lonewolf_extension::discovery::Discovery;
use lonewolf_extension::iq::{
    IqError, IqErrorPayload, IqHandler, IqReply, IqRequest, IqRequestType, IqScope, PreparedSet,
    Requester, SessionIqHandler, XmlSpace,
};
use lonewolf_extension::policy::Verdict;
use lonewolf_extension::presence::PresenceRequestType;
use lonewolf_storage::account::AccountKey;
use lonewolf_storage::{RedbRead, RedbStorage, Storage};
use lonewolf_util::arena::{Arena, ArenaRead, ChunkAllocator};
use lonewolf_xmpp::jid::{Jid, JidRef};
use lonewolf_xmpp::stanza::{
    ApplicationCondition, Element, IqType, Stanza, StanzaError, StanzaErrorClass,
    StanzaErrorCondition, StanzaErrorText, StanzaRef, XML_NAMESPACE,
};

use super::Origin;
use super::checks::{self, Snapshot};
use crate::delivery::{
    EffectsDiagnostics, EffectsError, EffectsIdentity, Pending, RouterDelivery, after_turn,
    commit_and_deliver, report_failure, report_handler_failure, report_server_failure,
    storage_failure,
};
use crate::order::Ticket;
use crate::router::iq_requests::ID_PREFIX;
use crate::router::local::SessionLiveness;
use crate::router::{Destination, MailboxEntry, RoutedStanza, RouterError, RouterHandle};
use crate::stages::iq::{
    IqTarget, ReplyError, error_reply_omitting_payload, iq_requester, iq_target,
    require_iq_account, result_reply,
};
use crate::stages::policy::Selection;
use crate::stages::{Stage, StageFailure};

pub(crate) enum IqInput<A: ChunkAllocator> {
    Owned {
        request: Stanza,
        arena: Arena<A>,
        sender: Jid,
    },
    Routed(RoutedStanza<A>),
}

impl<A: ChunkAllocator + Clone> IqInput<A> {
    fn addressed_to(&self) -> Result<Option<JidRef<'_>>, StageFailure> {
        Ok(match self {
            Self::Owned { request, arena, .. } => request.resolve(arena)?.to()?,
            Self::Routed(stanza) => stanza.resolve()?.to()?,
        })
    }

    /// Whether the target's host answers this `set` from a read snapshot.
    fn is_query(
        &self,
        router: &RouterHandle<A>,
        destination: Destination,
    ) -> Result<bool, StageFailure> {
        match self {
            Self::Owned { request, arena, .. } => {
                addresses_query(router, &request.resolve(arena)?, destination)
            }
            Self::Routed(stanza) => addresses_query(router, &stanza.resolve()?, destination),
        }
    }

    fn id(&self) -> Result<Option<&str>, StageFailure> {
        Ok(match self {
            Self::Owned { request, arena, .. } => request.resolve(arena)?.id()?,
            Self::Routed(stanza) => stanza.resolve()?.id()?,
        })
    }

    pub(crate) fn into_routed(self) -> Result<RoutedStanza<A>, StageFailure> {
        match self {
            Self::Owned {
                request,
                mut arena,
                sender,
            } => {
                let stanza = request.derive_in(&mut arena)?.from(Some(sender))?.build()?;
                Ok(RoutedStanza::from_parts(stanza, arena))
            }
            Self::Routed(stanza) => Ok(stanza),
        }
    }

    async fn check_policy(
        &self,
        router: &RouterHandle<A>,
        storage: &RedbStorage,
        source: Option<&AccountKey>,
        recipient: Option<&AccountKey>,
        snapshot: Snapshot<'_>,
        selection: Selection,
    ) -> Result<Verdict, StageFailure> {
        match self {
            Self::Owned {
                request,
                arena,
                sender,
            } => {
                checks::check_selected(
                    (router, storage),
                    source,
                    recipient,
                    &request.resolve(arena)?,
                    Some(sender.resolve(arena)?),
                    snapshot,
                    selection,
                )
                .await
            }
            Self::Routed(stanza) => {
                checks::check_selected(
                    (router, storage),
                    source,
                    recipient,
                    &stanza.resolve()?,
                    None,
                    snapshot,
                    selection,
                )
                .await
            }
        }
    }

    pub(crate) fn into_owned(
        self,
        allocator: &A,
    ) -> Result<(Stanza, Arena<A>, Option<Jid>), StageFailure> {
        match self {
            Self::Owned {
                request,
                arena,
                sender,
            } => Ok((request, arena, Some(sender))),
            Self::Routed(routed) => {
                let mut arena = Arena::try_new_in(Default::default(), allocator.clone())?;
                let request = routed.resolve()?.clone_in(&mut arena)?;
                Ok((request, arena, None))
            }
        }
    }
}

fn addresses_query<A: ChunkAllocator + Clone, R: ArenaRead>(
    router: &RouterHandle<A>,
    view: &StanzaRef<'_, R>,
    destination: Destination,
) -> Result<bool, StageFailure> {
    let Some(registry) = view
        .to()?
        .and_then(|to| router.iq_handlers(to.domainpart()))
    else {
        return Ok(false);
    };
    let payload = view.children()?.next().transpose()?.ok_or(StageFailure)?;
    Ok(registry.is_query(iq_scope(destination)?, payload.namespace(), payload.name()))
}

fn iq_scope(destination: Destination) -> Result<IqScope, StageFailure> {
    match destination {
        Destination::Account => Ok(IqScope::Account),
        Destination::Server => Ok(IqScope::Server),
        _ => Err(StageFailure),
    }
}

pub(crate) struct IqAnswer<A: ChunkAllocator> {
    pub(crate) request: Stanza,
    pub(crate) arena: Arena<A>,
    /// None uses the sender validated by the routed ingress.
    pub(crate) sender: Option<Jid>,
    pub(crate) response: Arena<A>,
    pub(crate) reply: Result<Option<Element>, IqError>,
    pub(crate) results: Vec<Stanza>,
}

pub(crate) struct IqCompletion<A: ChunkAllocator> {
    /// Write these entries before the answer to preserve mailbox order.
    pub(crate) queued: Vec<MailboxEntry<A>>,
    pub(crate) answer: IqAnswer<A>,
}

pub(crate) enum IqPending<A: ChunkAllocator> {
    Get(Pending<Result<IqCompletion<A>, StageFailure>>),
    Set {
        pending: Pending<Result<Vec<MailboxEntry<A>>, EffectsError>>,
        answer: IqAnswer<A>,
    },
}

impl<A: ChunkAllocator> IqPending<A> {
    pub(crate) async fn turned(&mut self) {
        match self {
            Self::Get(pending) => pending.turned().await,
            Self::Set { pending, .. } => pending.turned().await,
        }
    }
    pub(crate) async fn finished(self) -> Option<Result<IqCompletion<A>, StageFailure>> {
        match self {
            Self::Get(pending) => pending.finished().await,
            Self::Set { pending, answer } => pending.finished().await.map(|result| {
                result
                    .map(|queued| IqCompletion { queued, answer })
                    .map_err(|_| StageFailure)
            }),
        }
    }
}

pub(crate) enum IqDisposition<A: ChunkAllocator> {
    Done,
    OutboundBlocked(IqInput<A>),
    PolicyRejected {
        input: IqInput<A>,
        condition: StanzaErrorCondition,
        application: Option<ApplicationCondition>,
        text: StanzaErrorText,
    },
    Unavailable {
        input: IqInput<A>,
        condition: StanzaErrorCondition,
        /// Retains the response budget until the origin queues the error.
        response: Option<Arena<A>>,
        kind: UnavailableKind,
    },
    Answer(IqAnswer<A>),
    Ordered(IqPending<A>),
    SessionIq {
        handler: Arc<dyn SessionIqHandler<A>>,
        request: Stanza,
        arena: Arena<A>,
        sender: Jid,
        response: Arena<A>,
    },
}

#[derive(Clone, Copy)]
pub(crate) enum UnavailableKind {
    Handler,
    Resource,
    Remote,
}

pub(crate) async fn handle<A: ChunkAllocator + Clone + 'static>(
    stage: &Stage<'_, A>,
    origin: &Origin<'_, A>,
    input: IqInput<A>,
    destination: Destination,
    kind: IqType,
) -> Result<IqDisposition<A>, StageFailure> {
    let request_type = match kind {
        IqType::Get => Some(IqRequestType::Get),
        IqType::Set => Some(IqRequestType::Set),
        _ => None,
    };
    if matches!(
        destination,
        Destination::Resource | Destination::ServerResource
    ) {
        return handle_resource(stage, origin, input, destination, request_type).await;
    }
    let policies = policy_needed(
        stage.router,
        origin.sender(),
        &input,
        destination,
        origin.session().is_some() && stage.router.federation_enabled(),
    )?;
    let target_account = if destination == Destination::Account
        && (matches!(&input, IqInput::Routed(_)) || policies)
    {
        let to = input.addressed_to()?.ok_or(StageFailure)?;
        Some(AccountKey::try_from(to.bare())?)
    } else {
        None
    };
    let addressed_peer = input.addressed_to()?.is_some_and(|target| {
        origin
            .sender()
            .is_none_or(|source| source.as_str() != target.bare().as_str())
    });
    let account_or_server = matches!(destination, Destination::Account | Destination::Server);
    let explicit_set = addressed_peer
        && account_or_server
        && request_type == Some(IqRequestType::Set)
        && checks::explicit_applies(stage.router, origin.sender(), target_account.as_ref())
        && !input.is_query(stage.router, destination)?;
    let selection = if policies {
        Selection::All
    } else {
        Selection::Explicit
    };
    let ordered = if addressed_peer && !explicit_set {
        checks::fix_explicit_snapshot(
            stage.router,
            stage.storage,
            origin.sender(),
            target_account.as_ref(),
        )
        .await?
    } else {
        None
    };
    if policies || explicit_set || ordered.is_some() {
        let snapshot = ordered
            .as_ref()
            .map_or(Snapshot::Fresh, |(read, _)| Snapshot::Ordered(read));
        let verdict = input
            .check_policy(
                stage.router,
                stage.storage,
                origin.sender(),
                target_account.as_ref(),
                snapshot,
                selection,
            )
            .await?;
        if verdict != Verdict::Allow {
            return Ok(policy_disposition(input, verdict));
        }
    }
    if account_or_server && let Some(request_type) = request_type {
        return handle_admitted_request(
            stage,
            origin,
            input,
            destination,
            request_type,
            RequestAdmission {
                target_account,
                ordered,
                explicit_set,
            },
        )
        .await;
    }
    let mut admission = ordered.map(|(_, ticket)| ticket);
    if let Some(ticket) = &mut admission {
        ticket.turn().await;
    }
    if (admission.is_some() || destination == Destination::Remote)
        && origin
            .session()
            .is_some_and(|session| !session.liveness().is_alive())
    {
        return Ok(IqDisposition::Done);
    }
    dispose_unhandled(stage, origin, input, destination, request_type)
}

async fn handle_resource<A: ChunkAllocator + Clone + 'static>(
    stage: &Stage<'_, A>,
    origin: &Origin<'_, A>,
    input: IqInput<A>,
    destination: Destination,
    request_type: Option<IqRequestType>,
) -> Result<IqDisposition<A>, StageFailure> {
    // Every error for a resource comes from the routed form, so each repeats the payload under the same limit.
    let stanza = input.into_routed()?;
    if destination == Destination::ServerResource
        && let Some(source) = origin.sender()
        && Selection::Explicit.configured(stage.router, source.domain())
    {
        let verdict = checks::check_selected(
            (stage.router, stage.storage),
            Some(source),
            None,
            &stanza.resolve()?,
            None,
            Snapshot::Fresh,
            Selection::Explicit,
        )
        .await?;
        if verdict != Verdict::Allow {
            return Ok(policy_disposition(IqInput::Routed(stanza), verdict));
        }
    }
    let to = stanza.resolve()?.to()?.ok_or(StageFailure)?;
    if to.localpart().is_none() {
        return Ok(if request_type.is_some() {
            IqDisposition::Unavailable {
                input: IqInput::Routed(stanza),
                condition: StanzaErrorCondition::ServiceUnavailable,
                response: None,
                kind: UnavailableKind::Resource,
            }
        } else {
            IqDisposition::Done
        });
    }
    let target = AccountKey::try_from(to.bare())?;
    let source = origin.sender().cloned();
    let liveness = origin.session().map(|session| session.liveness());
    let outcome = if origin.detaches() {
        let router = stage.router.clone();
        let storage = stage.storage.clone();
        Pending::spawn(stage.work.start(), async move {
            ResourceIqWork {
                source,
                liveness,
                router: &router,
                storage: &storage,
                target,
                request: request_type.is_some(),
                input: stanza,
            }
            .run()
            .await
        })
        .finished()
        .await
        .ok_or(StageFailure)??
    } else {
        ResourceIqWork {
            source,
            liveness,
            router: stage.router,
            storage: stage.storage,
            target,
            request: request_type.is_some(),
            input: stanza,
        }
        .run()
        .await?
    };
    resource_disposition(outcome, request_type.is_some(), origin)
}

fn resource_disposition<A: ChunkAllocator>(
    outcome: ResourceOutcome<A>,
    request: bool,
    origin: &Origin<'_, A>,
) -> Result<IqDisposition<A>, StageFailure> {
    match outcome {
        ResourceOutcome::Policy { input, verdict } => Ok(policy_disposition(input, verdict)),
        ResourceOutcome::Admitted { input, result } => match result {
            Ok(()) => Ok(IqDisposition::Done),
            Err(error) if !request => {
                if matches!(origin, Origin::Session(_)) {
                    tracing::debug!(stanza_kind = "iq", outcome = ?error, "IQ response delivery failed");
                }
                Ok(IqDisposition::Done)
            }
            Err(RouterError::Unavailable | RouterError::Stopped) => Err(StageFailure),
            Err(error) => Ok(IqDisposition::Unavailable {
                input,
                condition: if matches!(
                    error,
                    RouterError::Busy | RouterError::ResourceLimit | RouterError::NamespaceLimit
                ) {
                    StanzaErrorCondition::ResourceConstraint
                } else {
                    StanzaErrorCondition::ServiceUnavailable
                },
                response: None,
                kind: UnavailableKind::Resource,
            }),
        },
    }
}

fn dispose_unhandled<A: ChunkAllocator + Clone>(
    stage: &Stage<'_, A>,
    origin: &Origin<'_, A>,
    input: IqInput<A>,
    destination: Destination,
    request_type: Option<IqRequestType>,
) -> Result<IqDisposition<A>, StageFailure> {
    if destination == Destination::Remote
        && !matches!(origin, Origin::Remote { .. })
        && stage.router.federation_enabled()
    {
        let stanza = input.into_routed()?;
        let Err(error) = stage.router.route_remote(stanza.clone()) else {
            return Ok(IqDisposition::Done);
        };
        if request_type.is_none() {
            return Ok(IqDisposition::Done);
        }
        return Ok(IqDisposition::Unavailable {
            input: IqInput::Routed(stanza),
            condition: remote_route_condition(error),
            response: None,
            kind: UnavailableKind::Remote,
        });
    }
    if request_type.is_none() {
        let to_requester = match destination {
            Destination::Server => origin.session().is_some(),
            Destination::Account => true,
            _ => false,
        };
        if to_requester && input.id()?.is_some_and(|id| id.starts_with(ID_PREFIX)) {
            stage.router.iq_requests().offer(&input.into_routed()?);
        }
        return Ok(IqDisposition::Done);
    }
    if destination == Destination::Remote && matches!(origin, Origin::Remote { .. }) {
        return Err(StageFailure);
    }
    let response = if matches!(&input, IqInput::Owned { .. }) {
        Some(Arena::try_new_in(
            Default::default(),
            stage.allocator.clone(),
        )?)
    } else {
        None
    };
    Ok(IqDisposition::Unavailable {
        input,
        condition: if destination == Destination::Remote {
            StanzaErrorCondition::RemoteServerNotFound
        } else {
            StanzaErrorCondition::ServiceUnavailable
        },
        response,
        kind: UnavailableKind::Handler,
    })
}

fn remote_route_condition(error: RouterError) -> StanzaErrorCondition {
    match error {
        RouterError::Busy
        | RouterError::ResourceLimit
        | RouterError::NamespaceLimit
        | RouterError::DirectedPresenceLimit => StanzaErrorCondition::ResourceConstraint,
        RouterError::RemoteUnsupported | RouterError::RemoteNotFound => {
            StanzaErrorCondition::RemoteServerNotFound
        }
        RouterError::RemoteTimeout => StanzaErrorCondition::RemoteServerTimeout,
        RouterError::InvalidTarget | RouterError::InvalidResource => {
            StanzaErrorCondition::BadRequest
        }
        RouterError::Stopped | RouterError::Unavailable => {
            StanzaErrorCondition::InternalServerError
        }
        RouterError::NotFound | RouterError::Offline => StanzaErrorCondition::ServiceUnavailable,
    }
}

fn policy_needed<A: ChunkAllocator + Clone>(
    router: &RouterHandle<A>,
    source: Option<&AccountKey>,
    input: &IqInput<A>,
    destination: Destination,
    remote_enabled: bool,
) -> Result<bool, StageFailure> {
    let local = destination == Destination::Account;
    if !(local || destination == Destination::Remote && remote_enabled) {
        return Ok(false);
    }
    let Some(to) = input.addressed_to()? else {
        return Ok(false);
    };
    Ok(
        source.is_none_or(|source| source.as_str() != to.bare().as_str())
            && (source.is_some_and(|source| !router.policies(source.domain()).is_empty())
                || (local && !router.policies(to.domainpart()).is_empty())),
    )
}

fn policy_disposition<A: ChunkAllocator>(input: IqInput<A>, verdict: Verdict) -> IqDisposition<A> {
    match verdict {
        Verdict::OutboundBlocked => IqDisposition::OutboundBlocked(input),
        Verdict::Reject {
            condition,
            application,
            text,
        } => IqDisposition::PolicyRejected {
            input,
            condition,
            application,
            text: text.unwrap_or_else(|| condition.default_text()),
        },
        Verdict::Allow | Verdict::Drop => IqDisposition::Done,
    }
}

pub(crate) struct ResourceIqWork<'a, A: ChunkAllocator> {
    pub(crate) source: Option<AccountKey>,
    pub(crate) liveness: Option<SessionLiveness>,
    pub(crate) router: &'a RouterHandle<A>,
    pub(crate) storage: &'a RedbStorage,
    pub(crate) target: AccountKey,
    pub(crate) request: bool,
    pub(crate) input: RoutedStanza<A>,
}

pub(crate) enum ResourceAuthorization<'a, A: ChunkAllocator> {
    Allowed {
        work: ResourceIqWork<'a, A>,
        subscribed: bool,
        ticket: Ticket,
    },
    Policy {
        input: IqInput<A>,
        verdict: Verdict,
    },
}

enum ResourceOutcome<A: ChunkAllocator> {
    Admitted {
        input: IqInput<A>,
        result: Result<(), RouterError>,
    },
    Policy {
        input: IqInput<A>,
        verdict: Verdict,
    },
}

impl<'a, A: ChunkAllocator + Clone> ResourceIqWork<'a, A> {
    async fn run(self) -> Result<ResourceOutcome<A>, StageFailure> {
        match self.authorize().await.map_err(|_| StageFailure)? {
            ResourceAuthorization::Policy { input, verdict } => {
                Ok(ResourceOutcome::Policy { input, verdict })
            }
            ResourceAuthorization::Allowed {
                work,
                subscribed,
                ticket,
            } => {
                let retained = work.input.clone();
                let result = work.admit(subscribed, ticket).await;
                Ok(ResourceOutcome::Admitted {
                    input: IqInput::Routed(retained),
                    result,
                })
            }
        }
    }

    pub(crate) async fn authorize(self) -> Result<ResourceAuthorization<'a, A>, RouterError> {
        let mut accounts = match &self.source {
            Some(source) => vec![source.clone()],
            None => vec![self.target.clone()],
        };
        if let Some(source) = &self.source
            && source != &self.target
        {
            accounts.push(self.target.clone());
        }
        let policies = self.source.as_ref() != Some(&self.target)
            && (self
                .source
                .as_ref()
                .is_some_and(|source| !self.router.policies(source.domain()).is_empty())
                || !self.router.policies(self.target.domain()).is_empty());
        if !self.request && !policies {
            let ticket = self.router.order().ticket(accounts);
            return Ok(ResourceAuthorization::Allowed {
                work: self,
                subscribed: false,
                ticket,
            });
        }
        let (transaction, ticket) = self
            .router
            .order()
            .read(accounts, || self.storage.begin_read())
            .await
            .map_err(|error| {
                report_failure(
                    storage_failure(
                        error,
                        if self.source.is_some() {
                            "resource_iq_begin_read"
                        } else {
                            "iq_resource_begin_read"
                        },
                    ),
                    &self.target,
                );
                RouterError::Unavailable
            })?;
        if policies {
            let verdict = checks::check_selected(
                (self.router, self.storage),
                self.source.as_ref(),
                Some(&self.target),
                &self.input.resolve().map_err(|_| RouterError::Unavailable)?,
                None,
                Snapshot::Ordered(&transaction),
                Selection::All,
            )
            .await
            .map_err(|_| RouterError::Unavailable)?;
            if verdict != Verdict::Allow {
                drop(transaction);
                return Ok(ResourceAuthorization::Policy {
                    input: IqInput::Routed(self.input),
                    verdict,
                });
            }
        }
        let subscribed = if self.request {
            let observer = self
                .input
                .resolve()
                .map_err(|_| RouterError::InvalidTarget)?
                .from()
                .map_err(|_| RouterError::InvalidTarget)?
                .ok_or(RouterError::InvalidTarget)?;
            match self
                .router
                .presence_handlers(self.target.domain())
                .and_then(|handlers| handlers.find(PresenceRequestType::Available))
            {
                Some(handler) => handler
                    .visibility(&self.target, observer, &transaction)
                    .await
                    .map_err(|error| {
                        report_handler_failure(&error, &self.target);
                        RouterError::Unavailable
                    })?,
                None => false,
            }
        } else {
            false
        };
        drop(transaction);
        Ok(ResourceAuthorization::Allowed {
            work: self,
            subscribed,
            ticket,
        })
    }

    pub(crate) async fn admit(
        self,
        subscribed: bool,
        mut ticket: Ticket,
    ) -> Result<(), RouterError> {
        ticket.turn().await;
        if self
            .liveness
            .as_ref()
            .is_some_and(|liveness| !liveness.is_alive())
        {
            return Ok(());
        }
        let result = if self.request {
            self.router
                .route_iq_request_guarded(self.input, subscribed, self.liveness)
                .await
        } else {
            match self.liveness {
                Some(liveness) => self.router.route_full_guarded(self.input, liveness).await,
                None => self.router.route_full(self.input).await,
            }
        };
        drop(ticket);
        result
    }
}

enum Handler<A: ChunkAllocator> {
    Session(Arc<dyn SessionIqHandler<A>>),
    Regular {
        handler: Arc<dyn IqHandler<A, RedbStorage>>,
        query: bool,
    },
    Absent,
}

fn lookup<A: ChunkAllocator + Clone, R: ArenaRead>(
    stage: &Stage<'_, A>,
    origin: &Origin<'_, A>,
    view: &StanzaRef<'_, R>,
    sender: JidRef<'_>,
    destination: Destination,
    kind: IqRequestType,
) -> Result<Handler<A>, StageFailure> {
    let target = view.to()?.unwrap_or_else(|| sender.bare());
    let payload = view.children()?.next().transpose()?.ok_or(StageFailure)?;
    let scope = iq_scope(destination)?;
    let Some(registry) = stage.router.iq_handlers(target.domainpart()) else {
        return Ok(Handler::Absent);
    };
    if origin.session().is_some()
        && kind == IqRequestType::Set
        && scope == IqScope::Account
        && let Some(handler) = registry.find_session(payload.namespace(), payload.name())
    {
        return Ok(Handler::Session(Arc::clone(handler)));
    }
    let (namespace, name) = (payload.namespace(), payload.name());
    Ok(match registry.find(scope, kind, namespace, name) {
        Some(handler) => Handler::Regular {
            handler: Arc::clone(handler),
            query: kind == IqRequestType::Set && registry.is_query(scope, namespace, name),
        },
        None => Handler::Absent,
    })
}

fn effective_sender<'a, A: ChunkAllocator>(
    request: &Stanza,
    arena: &'a Arena<A>,
    sender: Option<Jid>,
) -> Result<JidRef<'a>, StageFailure> {
    Ok(match sender {
        Some(sender) => sender.resolve(arena)?,
        None => request.resolve(arena)?.from()?.ok_or(StageFailure)?,
    })
}

struct ReadAdmission {
    query: bool,
    ordered: Option<(RedbRead, Ticket)>,
}

struct RequestAdmission {
    target_account: Option<AccountKey>,
    ordered: Option<(RedbRead, Ticket)>,
    explicit_set: bool,
}

#[cfg(test)]
pub(crate) async fn handle_request<A: ChunkAllocator + Clone + 'static>(
    stage: &Stage<'_, A>,
    origin: &Origin<'_, A>,
    input: IqInput<A>,
    destination: Destination,
    kind: IqRequestType,
    target_account: Option<AccountKey>,
) -> Result<IqDisposition<A>, StageFailure> {
    handle_admitted_request(
        stage,
        origin,
        input,
        destination,
        kind,
        RequestAdmission {
            target_account,
            ordered: None,
            explicit_set: false,
        },
    )
    .await
}

async fn handle_admitted_request<A: ChunkAllocator + Clone + 'static>(
    stage: &Stage<'_, A>,
    origin: &Origin<'_, A>,
    input: IqInput<A>,
    destination: Destination,
    kind: IqRequestType,
    RequestAdmission {
        target_account,
        ordered,
        explicit_set,
    }: RequestAdmission,
) -> Result<IqDisposition<A>, StageFailure> {
    let response = if matches!(&input, IqInput::Owned { .. }) {
        Some(Arena::try_new_in(
            Default::default(),
            stage.allocator.clone(),
        )?)
    } else {
        None
    };
    let handler = match &input {
        IqInput::Owned {
            request,
            arena,
            sender,
        } => lookup(
            stage,
            origin,
            &request.resolve(arena)?,
            sender.resolve(arena)?,
            destination,
            kind,
        )?,
        IqInput::Routed(routed) => {
            let view = routed.resolve()?;
            lookup(
                stage,
                origin,
                &view,
                view.from()?.ok_or(StageFailure)?,
                destination,
                kind,
            )?
        }
    };
    if let Handler::Session(handler) = handler {
        let (request, arena, sender) = input.into_owned(stage.allocator)?;
        return Ok(IqDisposition::SessionIq {
            handler,
            request,
            arena,
            sender: sender.ok_or(StageFailure)?,
            response: response.ok_or(StageFailure)?,
        });
    }
    let target_account = if destination == Destination::Account && target_account.is_none() {
        Some(match &input {
            IqInput::Owned {
                request,
                arena,
                sender,
            } => {
                let sender = sender.resolve(arena)?;
                AccountKey::try_from(
                    request
                        .resolve(arena)?
                        .to()?
                        .unwrap_or_else(|| sender.bare())
                        .bare(),
                )?
            }
            IqInput::Routed(routed) => {
                AccountKey::try_from(routed.resolve()?.to()?.ok_or(StageFailure)?.bare())?
            }
        })
    } else {
        target_account
    };
    let Handler::Regular { handler, query } = handler else {
        return Ok(IqDisposition::Unavailable {
            input,
            condition: StanzaErrorCondition::ServiceUnavailable,
            response,
            kind: UnavailableKind::Handler,
        });
    };
    let (request, arena, sender) = input.into_owned(stage.allocator)?;
    let response = match response {
        Some(response) => response,
        None => Arena::try_new_in(Default::default(), stage.allocator.clone())?,
    };
    let answer = IqAnswer {
        request,
        arena,
        sender,
        response,
        reply: Ok(None),
        results: Vec::new(),
    };
    if kind == IqRequestType::Set && !query {
        return prepare_checked_set(stage, origin, answer, handler, target_account, explicit_set)
            .await;
    }
    let admission = ReadAdmission { query, ordered };
    prepare_ordered_read(stage, origin, answer, handler, target_account, admission).await
}

pub(crate) enum Diagnostics {
    Session(AccountKey),
    External(Box<str>),
}

impl Diagnostics {
    fn report(&self, failure: Failure, target: Option<&AccountKey>) {
        match self {
            Self::Session(account) => report_failure(failure, account),
            Self::External(domain) => match target {
                Some(account) => report_failure(failure, account),
                None => report_server_failure(failure, domain),
            },
        }
    }
}

fn diagnostic_account<'a, A: ChunkAllocator + Clone>(
    origin: &'a Origin<'_, A>,
    target: Option<&'a AccountKey>,
) -> Option<&'a AccountKey> {
    origin.sender().or(target)
}

#[cfg(test)]
pub(crate) async fn prepare_get<A: ChunkAllocator + Clone + 'static>(
    stage: &Stage<'_, A>,
    origin: &Origin<'_, A>,
    answer: IqAnswer<A>,
    handler: Arc<dyn IqHandler<A, RedbStorage>>,
    target_account: Option<AccountKey>,
) -> Result<IqDisposition<A>, StageFailure> {
    let admission = ReadAdmission {
        query: false,
        ordered: None,
    };
    prepare_ordered_read(stage, origin, answer, handler, target_account, admission).await
}

async fn prepare_ordered_read<A: ChunkAllocator + Clone + 'static>(
    stage: &Stage<'_, A>,
    origin: &Origin<'_, A>,
    answer: IqAnswer<A>,
    handler: Arc<dyn IqHandler<A, RedbStorage>>,
    target_account: Option<AccountKey>,
    ReadAdmission { query, ordered }: ReadAdmission,
) -> Result<IqDisposition<A>, StageFailure> {
    let received_at = crate::clock::wall_now();
    let sender = effective_sender(&answer.request, &answer.arena, answer.sender)?;
    let target = answer
        .request
        .resolve(&answer.arena)?
        .to()?
        .unwrap_or_else(|| sender.bare());
    let discovery = Arc::clone(
        stage
            .router
            .discovery(target.domainpart())
            .ok_or(StageFailure)?,
    );
    let delivery = RouterDelivery::new(
        stage.router,
        stage.storage,
        stage.allocator,
        origin.session(),
    );
    let (transaction, ticket) = if let Some(ordered) = ordered {
        ordered
    } else {
        stage
            .router
            .order()
            .fix(
                target_account.iter().cloned().collect(),
                stage.storage.begin_read(),
            )
            .await
            .map_err(|error| {
                origin.report(
                    storage_failure(
                        error,
                        if query {
                            "iq_query_begin_read"
                        } else {
                            "iq_get_begin_read"
                        },
                    ),
                    diagnostic_account(origin, target_account.as_ref()),
                );
                StageFailure
            })?
    };
    let diagnostics = match origin {
        Origin::Session(session) => Diagnostics::Session(session.account().clone()),
        Origin::Remote { local, .. } => Diagnostics::External(Box::from(*local)),
        Origin::Service { domain } => Diagnostics::External(Box::from(*domain)),
    };
    let IqAnswer {
        request,
        arena,
        sender,
        response,
        ..
    } = answer;
    let work = GetWork {
        query,
        received_at,
        diagnostics,
        target_account,
        transaction,
        handler,
        discovery,
        arena,
        request,
        sender,
        response,
        delivery,
    };
    let liveness = origin.session().map(|session| session.liveness());
    let pending = after_turn(
        stage.work.start(),
        ticket,
        origin.session().map(|session| session.mailbox()),
        move |queued, ticket| async move {
            if liveness.as_ref().is_some_and(|session| !session.is_alive()) {
                return Err(StageFailure);
            }
            let result = work.run(queued).await;
            drop(ticket);
            result
        },
    );
    Ok(IqDisposition::Ordered(IqPending::Get(pending)))
}

#[cfg(test)]
pub(crate) async fn prepare_set<A: ChunkAllocator + Clone + 'static>(
    stage: &Stage<'_, A>,
    origin: &Origin<'_, A>,
    answer: IqAnswer<A>,
    handler: Arc<dyn IqHandler<A, RedbStorage>>,
    target_account: Option<AccountKey>,
) -> Result<IqDisposition<A>, StageFailure> {
    prepare_checked_set(stage, origin, answer, handler, target_account, false).await
}

async fn prepare_checked_set<A: ChunkAllocator + Clone + 'static>(
    stage: &Stage<'_, A>,
    origin: &Origin<'_, A>,
    mut answer: IqAnswer<A>,
    handler: Arc<dyn IqHandler<A, RedbStorage>>,
    target_account: Option<AccountKey>,
    explicit: bool,
) -> Result<IqDisposition<A>, StageFailure> {
    let received_at = crate::clock::wall_now();
    let sender = effective_sender(&answer.request, &answer.arena, answer.sender)?;
    let target = answer
        .request
        .resolve(&answer.arena)?
        .to()?
        .unwrap_or_else(|| sender.bare());
    let discovery = Arc::clone(
        stage
            .router
            .discovery(target.domainpart())
            .ok_or(StageFailure)?,
    );
    let delivery = RouterDelivery::new(
        stage.router,
        stage.storage,
        stage.allocator,
        origin.session(),
    );
    let liveness = origin.session().map(|session| session.liveness());
    let (planned, early) = {
        let prepared = handler
            .prepare_set(
                request_context(
                    &answer.request,
                    &answer.arena,
                    answer.sender,
                    &discovery,
                    &delivery,
                    None,
                    received_at,
                )?,
                stage.storage,
                &delivery,
                &mut answer.response,
            )
            .await;
        match prepared {
            Ok(PreparedSet::Unplanned) => (None, None),
            Ok(PreparedSet::Planned(planned)) => (Some(planned), None),
            Ok(PreparedSet::Unchanged) => (None, Some(Ok(()))),
            Err(error) => (None, Some(Err(error))),
        }
    };
    if liveness.as_ref().is_some_and(|session| !session.is_alive()) {
        return Ok(IqDisposition::Done);
    }
    if let Some(early) = early {
        drop(planned);
        return Ok(match early {
            Ok(()) => {
                answer.reply = Ok(None);
                IqDisposition::Answer(answer)
            }
            Err(error) => refused_set(origin, answer, error, target_account.as_ref()),
        });
    }
    let mut transaction = stage.storage.begin_write().await.map_err(|error| {
        origin.report(
            storage_failure(error, "iq_set_begin_write"),
            diagnostic_account(origin, target_account.as_ref()),
        );
        StageFailure
    })?;
    if liveness.as_ref().is_some_and(|session| !session.is_alive()) {
        return Ok(IqDisposition::Done);
    }
    let read_policy = || async {
        stage.storage.begin_read().await.map_err(|error| {
            origin.report(
                storage_failure(error, "iq_set_policy_begin_read"),
                diagnostic_account(origin, target_account.as_ref()),
            );
            StageFailure
        })
    };
    let mut presence_snapshot = if explicit {
        Some(read_policy().await?)
    } else {
        None
    };
    if explicit && let Some(snapshot) = presence_snapshot.as_ref() {
        let verdict = checks::check_selected(
            (stage.router, stage.storage),
            origin.sender(),
            target_account.as_ref(),
            &answer.request.resolve(&answer.arena)?,
            Some(sender),
            Snapshot::Ordered(snapshot),
            Selection::Explicit,
        )
        .await?;
        if verdict != Verdict::Allow {
            drop(planned);
            let input = match answer.sender {
                Some(sender) => IqInput::Owned {
                    request: answer.request,
                    arena: answer.arena,
                    sender,
                },
                None => IqInput::Routed(RoutedStanza::from_parts(answer.request, answer.arena)),
            };
            return Ok(policy_disposition(input, verdict));
        }
    }
    if liveness.as_ref().is_some_and(|session| !session.is_alive()) {
        return Ok(IqDisposition::Done);
    }
    let account = require_iq_account(&transaction, target_account.as_ref()).await;
    let reply = match (account, planned) {
        (Err(error), _) => Err(error.into()),
        (Ok(()), Some(planned)) => {
            planned
                .apply(&mut transaction, &delivery, &mut answer.response)
                .await
        }
        (Ok(()), None) => {
            handler
                .set(
                    request_context(
                        &answer.request,
                        &answer.arena,
                        answer.sender,
                        &discovery,
                        &delivery,
                        None,
                        received_at,
                    )?,
                    &mut transaction,
                    &delivery,
                    &mut answer.response,
                )
                .await
        }
    };
    if liveness.as_ref().is_some_and(|session| !session.is_alive()) {
        return Ok(IqDisposition::Done);
    }
    match reply {
        Ok(IqReply {
            payload,
            mut effects,
            results,
        }) => {
            answer.reply = Ok(payload);
            answer.results = results;
            if explicit {
                effects.accounts.extend(
                    origin
                        .sender()
                        .into_iter()
                        .chain(target_account.as_ref())
                        .cloned(),
                );
                effects
                    .accounts
                    .sort_unstable_by(|left, right| left.as_str().cmp(right.as_str()));
                effects.accounts.dedup();
            }
            if presence_snapshot.is_none()
                && stage
                    .router
                    .presence_effects_need_snapshot(&effects.accounts)
            {
                presence_snapshot = Some(read_policy().await?);
                if liveness.as_ref().is_some_and(|session| !session.is_alive()) {
                    return Ok(IqDisposition::Done);
                }
            }
            let identity = match origin {
                Origin::Session(session) => EffectsIdentity::Account(session.account().clone()),
                Origin::Remote { local, .. } => target_account.map_or_else(
                    || EffectsIdentity::Server(Box::from(*local)),
                    EffectsIdentity::Account,
                ),
                Origin::Service { domain } => target_account.map_or_else(
                    || EffectsIdentity::Server(Box::from(*domain)),
                    EffectsIdentity::Account,
                ),
            };
            let pending = commit_and_deliver(
                stage.work.start(),
                Arc::clone(stage.router.order()),
                transaction,
                effects,
                delivery.with_presence_snapshot(presence_snapshot.map(Arc::new)),
                origin.session().map(|session| session.mailbox()),
                EffectsDiagnostics {
                    identity,
                    commit_operation: "iq_set_commit",
                    delivery_operation: "iq_set_effects",
                },
            );
            Ok(IqDisposition::Ordered(IqPending::Set { pending, answer }))
        }
        Err(error) => {
            drop(transaction);
            Ok(refused_set(origin, answer, error, target_account.as_ref()))
        }
    }
}

fn refused_set<A: ChunkAllocator + Clone>(
    origin: &Origin<'_, A>,
    mut answer: IqAnswer<A>,
    error: IqError,
    target: Option<&AccountKey>,
) -> IqDisposition<A> {
    if let Some(failure) = error.handler_error().failure() {
        origin.report(failure, diagnostic_account(origin, target));
    }
    answer.reply = Err(error);
    IqDisposition::Answer(answer)
}

fn request_context<'a, A: ChunkAllocator + Clone>(
    request: &Stanza,
    arena: &'a Arena<A>,
    sender: Option<Jid>,
    discovery: &'a Discovery,
    delivery: &'a RouterDelivery<A>,
    requester: Option<Requester>,
    received_at: SystemTime,
) -> Result<IqRequest<'a, A>, StageFailure> {
    let sender = effective_sender(request, arena, sender)?;
    let view = request.resolve(arena)?;
    Ok(IqRequest {
        sender,
        target: view.to()?.unwrap_or_else(|| sender.bare()),
        discovery,
        sessions: delivery,
        requester,
        lang: view.lang()?,
        space: view
            .attribute("space", XML_NAMESPACE)?
            .map(XmlSpace::from_attribute),
        received_at,
        payload: view.children()?.next().transpose()?.ok_or(StageFailure)?,
    })
}

pub(crate) struct GetWork<A: ChunkAllocator> {
    /// The request is a `set` that only reads.
    pub(crate) query: bool,
    pub(crate) received_at: SystemTime,
    pub(crate) diagnostics: Diagnostics,
    pub(crate) target_account: Option<AccountKey>,
    pub(crate) transaction: RedbRead,
    pub(crate) handler: Arc<dyn IqHandler<A, RedbStorage>>,
    pub(crate) discovery: Arc<Discovery>,
    pub(crate) arena: Arena<A>,
    pub(crate) request: Stanza,
    pub(crate) sender: Option<Jid>,
    pub(crate) response: Arena<A>,
    pub(crate) delivery: RouterDelivery<A>,
}

impl<A: ChunkAllocator + Clone> GetWork<A> {
    async fn query(&mut self) -> Result<Result<IqReply<A>, IqError>, StageFailure> {
        let account = self.target_account.as_ref();
        if let Err(error) = require_iq_account(&self.transaction, account).await {
            return Ok(Err(error.into()));
        }
        let request = request_context(
            &self.request,
            &self.arena,
            self.sender,
            &self.discovery,
            &self.delivery,
            None,
            self.received_at,
        )?;
        Ok(self
            .handler
            .query(request, &self.transaction, &mut self.response)
            .await)
    }

    async fn get(&mut self) -> Result<Result<IqReply<A>, IqError>, StageFailure> {
        let target = match iq_target(&self.transaction, self.target_account.as_ref()).await {
            Ok(target) => target,
            Err(error) => return Ok(Err(error.into())),
        };
        let sender = effective_sender(&self.request, &self.arena, self.sender)?;
        let requester = match target {
            IqTarget::Server => None,
            IqTarget::Present => {
                let requester = iq_requester(
                    self.delivery.router(),
                    self.target_account.as_ref().ok_or(StageFailure)?,
                    sender,
                    &self.transaction,
                )
                .await;
                match requester {
                    Ok(requester) => Some(requester),
                    Err(error) => return Ok(Err(error.into())),
                }
            }
            IqTarget::Missing => Some(
                if sender.bare().as_str()
                    == self.target_account.as_ref().ok_or(StageFailure)?.as_str()
                {
                    Requester::Owner
                } else {
                    Requester::Other
                },
            ),
        };
        let request = request_context(
            &self.request,
            &self.arena,
            self.sender,
            &self.discovery,
            &self.delivery,
            requester,
            self.received_at,
        )?;
        Ok(match target {
            IqTarget::Missing => self
                .handler
                .get_missing_account(request, &mut self.response)
                .map(|payload| IqReply::new(payload, Effects::none())),
            IqTarget::Server | IqTarget::Present => {
                self.handler
                    .get(request, &self.transaction, &mut self.response)
                    .await
            }
        })
    }

    pub(crate) async fn run(
        mut self,
        queued: Vec<MailboxEntry<A>>,
    ) -> Result<IqCompletion<A>, StageFailure> {
        let reply = if self.query {
            self.query().await?
        } else {
            self.get().await?
        };
        drop(self.transaction);
        let (reply, results) = match reply {
            Ok(IqReply {
                payload,
                effects,
                results,
            }) => {
                (effects.deliver)(&self.delivery).await.map_err(|_| {
                    self.diagnostics.report(
                        Failure {
                            kind: FailureKind::Delivery,
                            operation: "iq_get_effects",
                        },
                        self.target_account.as_ref(),
                    );
                    StageFailure
                })?;
                (Ok(payload), results)
            }
            Err(error) => {
                if let Some(failure) = error.handler_error().failure() {
                    self.diagnostics
                        .report(failure, self.target_account.as_ref());
                }
                (Err(error), Vec::new())
            }
        };
        Ok(IqCompletion {
            queued,
            answer: IqAnswer {
                request: self.request,
                arena: self.arena,
                sender: self.sender,
                response: self.response,
                reply,
                results,
            },
        })
    }
}

pub(crate) enum AnswerStanzas<A: ChunkAllocator> {
    One {
        stanza: Stanza,
        arena: Arena<A>,
    },
    /// Every stanza goes to the requester's one queue, so they split the arena's retained-storage charge.
    Shared(Vec<RoutedStanza<A>>),
}

pub(crate) fn render_answer<A: ChunkAllocator + Clone>(
    origin: &Origin<'_, A>,
    allocator: &A,
    answer: IqAnswer<A>,
) -> Result<AnswerStanzas<A>, ReplyError> {
    let IqAnswer {
        request,
        arena,
        sender,
        mut response,
        reply,
        mut results,
    } = answer;
    match reply {
        Err(error) => match error.payload() {
            IqErrorPayload::Include => include_error_reply(
                allocator,
                &request,
                arena,
                sender,
                error.handler_error().stanza_error(),
            ),
            IqErrorPayload::Omit => {
                let mut response = Arena::try_new_in(Default::default(), allocator.clone())?;
                let view = request.resolve(&arena)?;
                let sender = match sender {
                    Some(sender) => sender.resolve(&arena)?,
                    None => view.from()?.ok_or(ReplyError)?,
                };
                let stanza = error_reply_omitting_payload(
                    &view,
                    sender,
                    error.handler_error().stanza_error(),
                    &mut response,
                )?;
                Ok(AnswerStanzas::One {
                    stanza,
                    arena: response,
                })
            }
        },
        Ok(payload) => {
            let view = request.resolve(&arena)?;
            let sender_ref = match sender {
                Some(sender) => sender.resolve(&arena)?,
                None => view.from()?.ok_or(ReplyError)?,
            };
            for result in &results {
                let target = if !matches!(origin, Origin::Remote { .. }) {
                    result.resolve(&response)?.to()?.map(|to| to.as_str())
                } else {
                    result
                        .resolve(&response)
                        .ok()
                        .and_then(|view| view.to().ok().flatten())
                        .map(|to| to.as_str())
                };
                if target != Some(sender_ref.as_str()) {
                    match origin {
                        Origin::Session(session) => {
                            tracing::error!(account_jid = ?session.account().as_str(), operation = "iq_results", outcome = "misaddressed", "internal operation failed")
                        }
                        Origin::Remote { local, .. } | Origin::Service { domain: local } => {
                            if let Some(target) = view.to()?.filter(|to| to.localpart().is_some()) {
                                tracing::error!(account_jid = ?target.bare().as_str(), operation = "iq_results", outcome = "misaddressed", "internal operation failed");
                            } else {
                                tracing::error!(
                                    local_domain = *local,
                                    operation = "iq_results",
                                    outcome = "misaddressed",
                                    "internal operation failed"
                                );
                            }
                        }
                    }
                    return include_error_reply(
                        allocator,
                        &request,
                        arena,
                        sender,
                        StanzaErrorCondition::InternalServerError.into(),
                    );
                }
            }
            let stanza = match result_reply(&view, sender_ref, payload, &mut response) {
                // The content can leave too little room for the reply around it, and a retry would not help.
                Err(error) if error.exceeds_stanza_limit() => {
                    return include_error_reply(
                        allocator,
                        &request,
                        arena,
                        sender,
                        StanzaError {
                            class: StanzaErrorClass::Cancel,
                            ..StanzaErrorCondition::ResourceConstraint.into()
                        },
                    );
                }
                stanza => stanza?,
            };
            if results.is_empty() {
                Ok(AnswerStanzas::One {
                    stanza,
                    arena: response,
                })
            } else {
                results.push(stanza);
                Ok(AnswerStanzas::Shared(RoutedStanza::from_parts_shared(
                    results, response,
                )))
            }
        }
    }
}

fn include_error_reply<A: ChunkAllocator + Clone>(
    allocator: &A,
    request: &Stanza,
    arena: Arena<A>,
    sender: Option<Jid>,
    error: StanzaError,
) -> Result<AnswerStanzas<A>, ReplyError> {
    let (stanza, arena) = match sender {
        // The session's own parse arena is reused because its reply is written before the session reads another stanza.
        Some(sender) => request.into_error_reply(arena, allocator, Some(sender), error)?,
        None => {
            let view = request.resolve(&arena)?;
            view.error_reply(allocator, view.from()?, error)?
        }
    };
    Ok(AnswerStanzas::One { stanza, arena })
}

pub(crate) fn render_routed_omitted_error<A: ChunkAllocator + Clone>(
    allocator: &A,
    source: &RoutedStanza<A>,
    error: StanzaError,
) -> Result<RoutedStanza<A>, ReplyError> {
    let view = source.resolve()?;
    let mut response = Arena::try_new_in(Default::default(), allocator.clone())?;
    let stanza =
        error_reply_omitting_payload(&view, view.from()?.ok_or(ReplyError)?, error, &mut response)?;
    Ok(RoutedStanza::from_parts(stanza, response))
}
