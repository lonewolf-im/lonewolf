// SPDX-License-Identifier: Apache-2.0

mod account;
mod address;
mod admin;
mod disco;
mod form;
mod invite;
mod message;
mod metrics;
mod nick;
mod operator;
mod options;
mod owner;
mod presence;
mod register;
mod render;
mod room;
mod voice;

#[cfg(test)]
mod tests;

pub use operator::{delete_stored_room, stored_rooms};

use std::num::NonZeroUsize;
use std::sync::Arc;

use lonewolf_storage::muc::MucRoomReads;
use lonewolf_storage::{Storage, StorageError};
use lonewolf_util::arena::{ArenaRead, ChunkAllocator, HandleError};
use lonewolf_xmpp::jid::{JidRef, MAX_PART_LEN};
use lonewolf_xmpp::stanza::rsm;
use lonewolf_xmpp::stanza::{
    ElementRef, IqType, MessageType, NodeRef, PresenceType, RoutedStanza, STANZA_ERROR_NAMESPACE,
    Stanza, StanzaError, StanzaErrorClass, StanzaErrorCondition, StanzaRef, StanzaType,
};
use prometheus_client::collector::Collector;

use crate::delivery::{Failure, FailureKind, HandlerError};
use crate::discovery::{Query, QueryKind};
use crate::retained::RetainError;
use crate::service::{RoomDestruction, ServiceContext, ServiceHandler, ServiceRoom};
use crate::{
    Extension, ExtensionFactory, ExtensionFuture, HostOptions, OptionsError, RegistrationError,
    Slots,
};
use address::{Address, classify};
use admin::{AdminRequest, MAX_ADMIN_LIST_REPLY_BYTES, admin_envelope_len, page_request};
use disco::ServiceQuery;
use invite::UserMessage;
use message::{CopyRefusal, check_limits, groupchat_copy, submitted_form};
use metrics::{MucCollector, MucMetrics, RefusalReason};
use nick::Nick;
use operator::{operator_destroy, operator_rooms, storage_error};
use options::{MAX_AFFILIATIONS_PER_ROOM, MucOptions};
use render::{Refusal as ErrorSpec, Renderer, absent_reply, error_stanza, relayed_answer};
use room::{
    AFFILIATION_BYTES_PER_ENTRY, Command, CommandKind, Forgotten, Forward, ForwardId, HistoryCopy,
    InfoTarget, MAX_REQUEST_ID_BYTES, QueueBudgets, RecordOwner, Refusal, Refused, Registry,
    Render, Request, RequestKind, RoomRecord, RoomStore, StoredAffiliation, StoredRooms, domain_of,
};

pub const NAME: &str = "muc";
pub const NAMESPACE: &str = "http://jabber.org/protocol/muc";
const USER_NAMESPACE: &str = "http://jabber.org/protocol/muc#user";
const MAX_LANG_BYTES: usize = 64;
const OWNER_NAMESPACE: &str = "http://jabber.org/protocol/muc#owner";
const ADMIN_NAMESPACE: &str = "http://jabber.org/protocol/muc#admin";
/// The status of a presence about its recipient.
const SELF_STATUS: &str = "110";
/// The statuses of the answer to presence from a sender outside the room. XEP-0045 does not use them together when a
/// visit ends.
const NOT_JOINED_STATUSES: [&str; 3] = [SELF_STATUS, "307", "333"];
/// The stored rooms, or stored entries of one room, that one read returns.
const STORED_PAGE: NonZeroUsize = NonZeroUsize::new(256).unwrap();
/// The most address, nickname and reason bytes of admins, members and bans that any configuration lets one room hold.
const MAX_STORED_AFFILIATION_BYTES: usize = MAX_AFFILIATIONS_PER_ROOM * AFFILIATION_BYTES_PER_ENTRY;

/// The nickname that an occupant's presence names with status 303. An unavailable presence that carries it ends
/// no visit: the occupant stays in the room under that nickname.
///
/// # Errors
///
/// Returns the arena error when the stanza cannot be read.
pub fn renamed_to<'a, R: ArenaRead>(
    view: &StanzaRef<'a, R>,
) -> Result<Option<&'a str>, HandleError> {
    let Some(user) = view.child("x", USER_NAMESPACE)? else {
        return Ok(None);
    };
    let mut renamed = false;
    let mut nick = None;
    for node in user.children()? {
        let NodeRef::Element(child) = node? else {
            continue;
        };
        if child.namespace() != USER_NAMESPACE {
            continue;
        }
        match child.name() {
            "status" => renamed |= child.attribute("code", "")? == Some("303"),
            "item" if nick.is_none() => nick = child.attribute("nick", "")?,
            _ => {}
        }
    }
    Ok(nick.filter(|_| renamed))
}

/// Whether an unavailable presence from a room refuses an available one because its sender is not in the room. It ends
/// no visit.
///
/// # Errors
///
/// Returns the arena error when the stanza cannot be read.
pub fn is_not_joined<R: ArenaRead>(view: &StanzaRef<'_, R>) -> Result<bool, HandleError> {
    match view.child("x", USER_NAMESPACE)? {
        Some(user) => has_statuses(&user, NOT_JOINED_STATUSES),
        None => Ok(false),
    }
}

/// Whether an unavailable presence from an occupant address is about another occupant or another session.
///
/// Status 110 marks a presence about the recipient, and a room sends `<destroy/>` only to the occupant it removes. A
/// removal with neither counts as another occupant's, because the two look the same.
///
/// # Errors
///
/// Returns the arena error when the stanza cannot be read.
pub fn is_about_another<R: ArenaRead>(view: &StanzaRef<'_, R>) -> Result<bool, HandleError> {
    match view.child("x", USER_NAMESPACE)? {
        Some(user) => Ok(user.child("destroy", USER_NAMESPACE)?.is_none()
            && !has_statuses(&user, [SELF_STATUS])?),
        None => Ok(false),
    }
}

fn has_statuses<R: ArenaRead, const N: usize>(
    user: &ElementRef<'_, R>,
    statuses: [&str; N],
) -> Result<bool, HandleError> {
    let mut present = [false; N];
    for node in user.children()? {
        let NodeRef::Element(child) = node? else {
            continue;
        };
        if child.name() != "status" || child.namespace() != USER_NAMESPACE {
            continue;
        }
        let code = child.attribute("code", "")?;
        for (status, present) in statuses.iter().zip(&mut present) {
            *present |= code == Some(*status);
        }
    }
    Ok(present.iter().all(|present| *present))
}

const INTERNAL: HandlerError = HandlerError::Stanza(StanzaErrorCondition::InternalServerError);
const REPLY_FAILURE: HandlerError = HandlerError::Internal {
    condition: StanzaErrorCondition::InternalServerError,
    failure: Failure {
        kind: FailureKind::Delivery,
        operation: "muc_discovery_reply",
    },
};

pub struct MucFactory;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Limits {
    pub max_rooms: NonZeroUsize,
    pub max_occupants_per_room: NonZeroUsize,
    pub max_message_bytes: NonZeroUsize,
    pub max_history_messages: usize,
    /// Admins, members and outcasts of one room together, and the users whose voice one room remembers.
    pub max_affiliations_per_room: NonZeroUsize,
}

/// One conference domain served for one host.
#[derive(Debug, Eq, PartialEq)]
pub struct Service {
    host: Box<str>,
    domain: Box<str>,
    limits: Limits,
}

impl Service {
    pub fn host(&self) -> &str {
        &self.host
    }

    pub fn domain(&self) -> &str {
        &self.domain
    }

    pub fn limits(&self) -> Limits {
        self.limits
    }
}

/// Serves every conference domain of the hosts that enable it.
pub struct Muc<A: ChunkAllocator> {
    services: Box<[Service]>,
    registries: Box<[Registry<A>]>,
    forgotten: Arc<Forgotten>,
    metrics: Arc<MucMetrics>,
}

impl<A: ChunkAllocator, S: Storage> ExtensionFactory<A, S> for MucFactory {
    fn name(&self) -> &'static str {
        NAME
    }

    fn build(&self, hosts: &[HostOptions<'_>]) -> Result<Arc<dyn Extension<A, S>>, OptionsError> {
        Ok(Arc::new(Muc::<A>::from_hosts(hosts)?))
    }
}

impl<A: ChunkAllocator> Muc<A> {
    fn from_hosts(hosts: &[HostOptions<'_>]) -> Result<Self, OptionsError> {
        Self::build(hosts, QueueBudgets::PRODUCTION)
    }

    #[cfg(test)]
    fn from_hosts_with_budgets(
        hosts: &[HostOptions<'_>],
        budgets: QueueBudgets,
    ) -> Result<Self, OptionsError> {
        Self::build(hosts, budgets)
    }

    fn build(hosts: &[HostOptions<'_>], budgets: QueueBudgets) -> Result<Self, OptionsError> {
        let mut services: Vec<Service> = Vec::with_capacity(hosts.len());
        for host in hosts {
            let options = host.parse::<MucOptions>()?.unwrap_or_default();
            let fail = |reason: String| OptionsError {
                domain: host.domain.into(),
                reason,
            };
            let domain = options.conference_domain(host.domain).map_err(fail)?;
            let max_message_bytes = options.message_bytes_limit().map_err(fail)?;
            let max_history_messages = options.history_messages_limit().map_err(fail)?;
            let max_affiliations_per_room = options.affiliations_limit().map_err(fail)?;
            if hosts.iter().any(|enabling| enabling.domain == &*domain) {
                return Err(fail(format!(
                    "domain {domain:?} is a host that enables muc"
                )));
            }
            if services.iter().any(|service| service.domain == domain) {
                return Err(fail(format!(
                    "domain {domain:?} is already used by another host"
                )));
            }
            services.push(Service {
                host: host.domain.into(),
                domain,
                limits: Limits {
                    max_rooms: options.max_rooms,
                    max_occupants_per_room: options.max_occupants_per_room,
                    max_message_bytes,
                    max_history_messages,
                    max_affiliations_per_room,
                },
            });
        }
        let renderer: Arc<dyn Render<A>> = Arc::new(Renderer);
        let metrics = Arc::<MucMetrics>::default();
        let registries = services
            .iter()
            .map(|service| {
                Registry::new(
                    Arc::from(&*service.domain),
                    service.limits,
                    Arc::clone(&renderer),
                    budgets,
                    Arc::clone(&metrics),
                )
            })
            .collect();
        Ok(Self {
            services: services.into(),
            registries,
            forgotten: Arc::default(),
            metrics,
        })
    }

    pub fn services(&self) -> &[Service] {
        &self.services
    }

    fn service(&self, domain: &str) -> Option<(&Service, &Registry<A>)> {
        self.services
            .iter()
            .zip(&self.registries)
            .find(|(service, _)| &*service.domain == domain)
    }
}

impl<A: ChunkAllocator, S: Storage> Extension<A, S> for Muc<A> {
    fn name(&self) -> &'static str {
        NAME
    }

    fn register(
        self: Arc<Self>,
        host: &str,
        slots: &mut Slots<'_, A, S>,
    ) -> Result<(), RegistrationError> {
        let service = self
            .services
            .iter()
            .find(|service| &*service.host == host)
            .ok_or_else(|| RegistrationError::InvalidOptions {
                extension: NAME,
                reason: format!("host {host:?} was not built"),
            })?;
        let domain = service.domain.clone();
        slots.every_host_account(Arc::clone(&self) as _);
        slots.service(&domain, self)
    }
}

pub(super) fn internal<E>(_: E) -> StanzaErrorCondition {
    StanzaErrorCondition::InternalServerError
}

/// Whether the stanza may carry a room password, valid or not: a presence with a `<password/>`, a message whose
/// `muc#user` element holds one, such as an invitation returned with an error, or any `muc#owner` set, since both a
/// form and a destruction can carry one.
fn may_hold_room_secret<R: ArenaRead>(view: &StanzaRef<'_, R>) -> Result<bool, HandleError> {
    match view.stanza_type() {
        StanzaType::Presence(_) => presence::carries_password(view),
        StanzaType::Message(_) => {
            for child in view.children()? {
                let child = child?;
                if child.name() == "x"
                    && child.namespace() == USER_NAMESPACE
                    && child.child("password", USER_NAMESPACE)?.is_some()
                {
                    return Ok(true);
                }
            }
            Ok(false)
        }
        StanzaType::Iq(IqType::Set) => {
            for child in view.children()? {
                if child?.namespace() == OWNER_NAMESPACE {
                    return Ok(true);
                }
            }
            Ok(false)
        }
        _ => Ok(false),
    }
}

/// Whether the stanza's own `<error/>` names a condition that ends a visit: a delivery error of XEP-0045 section
/// 18.1.2, or `service-unavailable`, which RFC 6121 gives for a session that is gone.
fn ends_visit<R: ArenaRead>(view: &StanzaRef<'_, R>) -> Result<bool, HandleError> {
    let Some(error) = view.child("error", view.namespace().as_str())? else {
        return Ok(false);
    };
    for node in error.children()? {
        if let NodeRef::Element(condition) = node?
            && condition.namespace() == STANZA_ERROR_NAMESPACE
            && matches!(
                condition.name(),
                "gone"
                    | "item-not-found"
                    | "recipient-unavailable"
                    | "redirect"
                    | "remote-server-not-found"
                    | "remote-server-timeout"
                    | "service-unavailable"
            )
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Refuses an `id` that a full mailbox would have to hold in every queued command.
fn request_id<R: ArenaRead>(
    view: &StanzaRef<'_, R>,
) -> Result<Option<Box<str>>, StanzaErrorCondition> {
    match view.id().map_err(internal)? {
        Some(id) if id.len() > MAX_REQUEST_ID_BYTES => Err(StanzaErrorCondition::NotAcceptable),
        id => Ok(id.map(Box::from)),
    }
}

/// What an IQ request to an occupant asks for, where the room treats it apart.
#[derive(Clone, Copy, Eq, PartialEq)]
enum Asks {
    /// A vCard, which the occupant's server answers for its account.
    Account,
    Ping,
    Session,
}

#[derive(Debug, Eq, PartialEq)]
enum RoomRefusal {
    TooLarge,
    Condition(StanzaErrorCondition),
}

impl From<StanzaErrorCondition> for RoomRefusal {
    fn from(condition: StanzaErrorCondition) -> Self {
        Self::Condition(condition)
    }
}

impl From<RetainError> for RoomRefusal {
    fn from(error: RetainError) -> Self {
        match error {
            RetainError::TooLarge | RetainError::TooManyDeclarations => Self::TooLarge,
            RetainError::BadRequest => StanzaErrorCondition::BadRequest.into(),
            RetainError::StanzaLimit | RetainError::Internal => {
                StanzaErrorCondition::InternalServerError.into()
            }
        }
    }
}

impl From<CopyRefusal> for RoomRefusal {
    fn from(refusal: CopyRefusal) -> Self {
        match refusal {
            CopyRefusal::TooLarge => Self::TooLarge,
            CopyRefusal::Unavailable => StanzaErrorCondition::ResourceConstraint.into(),
            CopyRefusal::Internal => StanzaErrorCondition::InternalServerError.into(),
        }
    }
}

struct Call<'a, A: ChunkAllocator, S: Storage> {
    service: &'a Service,
    registry: &'a Registry<A>,
    forgotten: &'a Arc<Forgotten>,
    metrics: &'a MucMetrics,
    context: &'a ServiceContext<'a, A, S>,
}

impl<A: ChunkAllocator, S: Storage> Call<'_, A, S> {
    async fn handle(&self, stanza: &RoutedStanza<A>) -> Result<(), HandlerError> {
        let view = stanza.resolve().map_err(|_| INTERNAL)?;
        if may_hold_room_secret(&view).map_err(|_| INTERNAL)? {
            stanza.wipe_on_release();
        }
        let Some(to) = view.to().map_err(|_| INTERNAL)? else {
            return Ok(());
        };
        let address = classify(to);
        let from = view.from().map_err(|_| INTERNAL)?;
        let component_sender =
            from.is_some_and(|from| self.context.outbound.is_component_domain(from.domainpart()));
        let sender = from.map(|from| (Arc::<str>::from(from.as_str()), from.is_full()));
        let real = sender
            .clone()
            .and_then(|(sender, full)| full.then_some(sender));
        let refusal = match view.stanza_type() {
            StanzaType::Presence(PresenceType::Available | PresenceType::Unavailable) => {
                return self.presence(&view, address, component_sender, real).await;
            }
            StanzaType::Iq(IqType::Result | IqType::Error) => {
                return self.relay_answer(&view, address).await;
            }
            kind @ (StanzaType::Presence(_) | StanzaType::Message(MessageType::Error)) => {
                let queued = kind.is_error()
                    && !component_sender
                    && self.bounce(&view, address, real).map_err(|_| INTERNAL)?;
                if !queued {
                    tracing::debug!(
                        service_domain = self.service.domain(),
                        outcome = "ignored",
                        "conference stanza dropped"
                    );
                }
                return Ok(());
            }
            _ if component_sender && address.is_room_scoped() => {
                StanzaErrorCondition::ServiceUnavailable
            }
            StanzaType::Message(kind) if address.is_room_scoped() => {
                match self.room_message(&view, kind, address, real).await {
                    Ok(()) => return Ok(()),
                    Err(RoomRefusal::TooLarge) => {
                        return self.too_large(&view, RequestKind::Message).await;
                    }
                    Err(RoomRefusal::Condition(condition)) => condition,
                }
            }
            StanzaType::Message(_) => StanzaErrorCondition::ItemNotFound,
            StanzaType::Iq(_) if address == Address::Invalid => StanzaErrorCondition::ItemNotFound,
            StanzaType::Iq(kind) if address.is_room_scoped() => {
                match self.room_iq(&view, kind, address, sender).await {
                    Ok(()) => return Ok(()),
                    Err(RoomRefusal::TooLarge) => {
                        return self.too_large(&view, RequestKind::Iq).await;
                    }
                    Err(RoomRefusal::Condition(condition)) => condition,
                }
            }
            StanzaType::Iq(kind) => return self.service_discovery(&view, kind).await,
        };
        tracing::debug!(
            service_domain = self.service.domain(),
            outcome = "refused",
            "conference request refused"
        );
        Err(refusal.into())
    }

    async fn too_large<R: ArenaRead>(
        &self,
        view: &StanzaRef<'_, R>,
        kind: RequestKind,
    ) -> Result<(), HandlerError> {
        let error = StanzaError {
            class: StanzaErrorClass::Modify,
            ..StanzaErrorCondition::PolicyViolation.into()
        };
        self.refuse(view, kind, error).await
    }

    /// Queues the end of the sender's visit when its error names a condition that ends one. Returns whether the room
    /// took it, because an error is never answered.
    fn bounce<R: ArenaRead>(
        &self,
        view: &StanzaRef<'_, R>,
        address: Address<'_>,
        real: Option<Arc<str>>,
    ) -> Result<bool, HandleError> {
        let (Address::Room(room) | Address::Occupant { room, .. }, Some(real)) = (address, real)
        else {
            return Ok(false);
        };
        if !ends_visit(view)? {
            return Ok(false);
        }
        let command = Command {
            request: None,
            real,
            kind: CommandKind::Bounced,
            charge: None,
        };
        Ok(self.offer(room, command).is_ok())
    }

    /// Relays the answer to a forwarded request to its requester and drops any other IQ result or error.
    async fn relay_answer<R: ArenaRead>(
        &self,
        view: &StanzaRef<'_, R>,
        address: Address<'_>,
    ) -> Result<(), HandlerError> {
        let claimed = match (address, view.id(), view.from()) {
            (Address::Occupant { room, nick }, Ok(Some(id)), Ok(Some(from))) => self
                .registry
                .claim(room, id, nick.known(), from.as_str())
                .map(|entry| (room, entry)),
            _ => None,
        };
        let Some((room, entry)) = claimed else {
            tracing::debug!(
                service_domain = self.service.domain(),
                outcome = "unmatched",
                "conference iq answer dropped"
            );
            return Ok(());
        };
        let outbound = self.context.outbound;
        let mut arena = outbound.arena().map_err(|_| INTERNAL)?;
        let answer = relayed_answer(view, room, self.service.domain(), &entry, &mut arena)
            .map_err(|_| INTERNAL)?;
        let delivered = outbound
            .route(RoutedStanza::from_parts(answer, arena))
            .await;
        tracing::debug!(
            service_domain = self.service.domain(),
            outcome = if delivered.is_ok() {
                "relayed"
            } else {
                "undeliverable"
            },
            "conference iq answer relayed"
        );
        Ok(())
    }

    async fn service_discovery<R: ArenaRead>(
        &self,
        view: &StanzaRef<'_, R>,
        kind: IqType,
    ) -> Result<(), HandlerError> {
        let (query, paging) = match (kind, view.children().map_err(|_| INTERNAL)?.next()) {
            (IqType::Get, Some(child)) => {
                let child = child.map_err(|_| INTERNAL)?;
                let paging = rsm::Request::parse(&child);
                (Query::parse(child).map_err(|_| INTERNAL)?, paging)
            }
            _ => (None, Ok(None)),
        };
        let Some(query) = query else {
            return Err(StanzaErrorCondition::ServiceUnavailable.into());
        };
        if query.node.is_some() {
            return Err(StanzaErrorCondition::ItemNotFound.into());
        }
        let query = match query.kind {
            QueryKind::Info => ServiceQuery::Info,
            QueryKind::Items => {
                let paging = paging?;
                if let Some(paging) = &paging {
                    disco::check_paging(paging, MAX_PART_LEN)?;
                }
                ServiceQuery::Items(paging)
            }
        };
        let outbound = self.context.outbound;
        let mut arena = outbound.arena().map_err(|_| REPLY_FAILURE)?;
        let reply = disco::service_reply(view, query, self.registry.listing(), &mut arena)
            .map_err(|_| REPLY_FAILURE)?;
        let delivered = outbound.route(RoutedStanza::from_parts(reply, arena)).await;
        tracing::debug!(
            service_domain = self.service.domain(),
            outcome = if delivered.is_ok() {
                "answered"
            } else {
                "undeliverable"
            },
            "conference discovery answered"
        );
        delivered.map_err(|_| INTERNAL)
    }

    async fn presence<R: ArenaRead>(
        &self,
        view: &StanzaRef<'_, R>,
        address: Address<'_>,
        component_sender: bool,
        real: Option<Arc<str>>,
    ) -> Result<(), HandlerError> {
        let has_muc = presence::has_muc_element(view).map_err(|_| INTERNAL)?;
        let unavailable = view.stanza_type() == StanzaType::Presence(PresenceType::Unavailable);
        let refusal = match (address, real) {
            _ if component_sender => None,
            (Address::Room(_), _) if has_muc && !unavailable => {
                Some(StanzaErrorCondition::JidMalformed)
            }
            (Address::Occupant { room, nick }, Some(real)) => self
                .occupant_presence(view, room, &nick, real, unavailable)
                .await
                .err(),
            _ => None,
        };
        let Some(condition) = refusal else {
            return Ok(());
        };
        tracing::debug!(
            service_domain = self.service.domain(),
            outcome = "refused",
            "conference presence refused"
        );
        self.refuse(
            view,
            RequestKind::Presence { echo_muc: has_muc },
            condition.into(),
        )
        .await
    }

    async fn occupant_presence<R: ArenaRead>(
        &self,
        view: &StanzaRef<'_, R>,
        room: &str,
        nick: &Nick<'_>,
        real: Arc<str>,
        unavailable: bool,
    ) -> Result<(), StanzaErrorCondition> {
        let has_muc = presence::has_muc_element(view).map_err(internal)?;
        let outbound = self.context.outbound;
        let usable = nick.is_usable();
        let (asked, nick) = nick.shared();
        if unavailable {
            let status = presence::status_text(view).map_err(internal)?;
            let request = Request {
                // Nothing refuses a leave, so an ID over the limit is left out of the answer instead.
                id: view
                    .id()
                    .map_err(internal)?
                    .filter(|id| id.len() <= MAX_REQUEST_ID_BYTES)
                    .map(Box::from),
                kind: RequestKind::Presence { echo_muc: has_muc },
                nick: Some(asked),
                real: Arc::clone(&real),
                lang: view
                    .lang()
                    .map_err(internal)?
                    .filter(|lang| lang.len() <= MAX_LANG_BYTES)
                    .map(Box::from),
            };
            let command = Command {
                request: Some(request),
                real,
                kind: CommandKind::Leave { status },
                charge: None,
            };
            self.registry.deliver(room, command).await;
            return Ok(());
        }
        let request = Request {
            id: request_id(view)?,
            kind: RequestKind::Presence { echo_muc: has_muc },
            nick: Some(asked),
            real,
            lang: None,
        };
        if has_muc && !usable {
            return Err(StanzaErrorCondition::JidMalformed);
        }
        let mut build = outbound.arena().map_err(internal)?;
        let mut scratch = outbound.arena().map_err(internal)?;
        let retained = presence::retain(view, &mut build, &mut scratch).await?;
        let priority = presence::priority(view).map_err(internal)?;
        let kind = if has_muc {
            let remote = !outbound.is_local_host(domain_of(&request.real));
            CommandKind::Join {
                nick,
                presence: retained,
                priority,
                remote,
                history: presence::history_request(view).map_err(internal)?,
                password: presence::password(view).map_err(internal)?,
            }
        } else {
            CommandKind::Presence {
                nick,
                presence: retained,
                priority,
                usable,
            }
        };
        self.enqueue(room, request, kind).await
    }

    async fn room_iq<R: ArenaRead>(
        &self,
        view: &StanzaRef<'_, R>,
        kind: IqType,
        address: Address<'_>,
        sender: Option<(Arc<str>, bool)>,
    ) -> Result<(), RoomRefusal> {
        let (real, full) = sender.ok_or(StanzaErrorCondition::BadRequest)?;
        let id = request_id(view)?;
        let (room, nick) = match address {
            Address::Room(room) => (room, None),
            Address::Occupant { room, nick } => (room, Some(nick)),
            Address::Service | Address::Invalid => {
                return Err(StanzaErrorCondition::ItemNotFound.into());
            }
        };
        let child = view
            .children()
            .map_err(internal)?
            .next()
            .ok_or(StanzaErrorCondition::BadRequest)?
            .map_err(internal)?;
        if let Some(nick) = nick {
            let asks = match (kind, child.name(), child.namespace()) {
                (IqType::Get, "vCard", crate::vcard::NAMESPACE) => Asks::Account,
                (IqType::Get, "ping", crate::ping::NAMESPACE) => Asks::Ping,
                _ => Asks::Session,
            };
            return self.forward(view, room, &nick, real, id, asks).await;
        }
        let namespace = child.namespace();
        if (namespace == OWNER_NAMESPACE || namespace == ADMIN_NAMESPACE) && !full {
            return Err(StanzaErrorCondition::BadRequest.into());
        }
        let command = if namespace == OWNER_NAMESPACE {
            let outbound = self.context.outbound;
            CommandKind::Owner(owner::parse(kind, &child, || outbound.arena())?)
        } else if namespace == ADMIN_NAMESPACE {
            let outbound = self.context.outbound;
            let request = admin::parse(kind, &child, || outbound.arena())?;
            let budget = || -> Result<usize, StanzaErrorCondition> {
                let to = view
                    .to()
                    .map_err(internal)?
                    .ok_or(StanzaErrorCondition::InternalServerError)?;
                let envelope = admin_envelope_len(id.as_deref(), to.as_str(), &real);
                Ok(MAX_ADMIN_LIST_REPLY_BYTES.saturating_sub(envelope))
            };
            match request {
                AdminRequest::Roles(items) => CommandKind::Roles(items),
                AdminRequest::RoleList { role, paging } => CommandKind::RoleList {
                    role,
                    page: page_request(paging, budget()?),
                },
                AdminRequest::Affiliations(mut items) => {
                    for item in &mut items {
                        item.local = outbound.is_local_host(domain_of(&item.jid));
                    }
                    CommandKind::Affiliations {
                        remote: !outbound.is_local_host(domain_of(&real)),
                        items,
                    }
                }
                AdminRequest::AffiliationList {
                    affiliation,
                    paging,
                } => CommandKind::AffiliationList {
                    affiliation,
                    page: page_request(paging, budget()?),
                },
            }
        } else if namespace == register::NAMESPACE {
            CommandKind::Register {
                remote: !self.context.outbound.is_local_host(domain_of(&real)),
                request: register::parse(kind, &child)?,
            }
        } else if let Some(query) = Query::parse(child)
            .map_err(internal)?
            .filter(|_| kind == IqType::Get)
        {
            let target = match (query.kind, query.node) {
                (QueryKind::Info, None) => InfoTarget::Room,
                (QueryKind::Info, Some(disco::RESERVED_NICK_NODE)) => InfoTarget::ReservedNick,
                (QueryKind::Info, Some(disco::TRAFFIC_NODE)) => {
                    return Err(StanzaErrorCondition::FeatureNotImplemented.into());
                }
                (QueryKind::Items, None) => InfoTarget::RoomItems,
                (QueryKind::Info | QueryKind::Items, Some(_)) => {
                    return Err(StanzaErrorCondition::ItemNotFound.into());
                }
            };
            CommandKind::Info(target)
        } else {
            return Err(StanzaErrorCondition::ServiceUnavailable.into());
        };
        let request = Request {
            id,
            kind: RequestKind::Iq,
            nick: None,
            real,
            lang: None,
        };
        Ok(self.enqueue(room, request, command).await?)
    }

    /// Queues a bounded copy of an IQ request to the occupant `nick`, whatever its payload.
    async fn forward<R: ArenaRead>(
        &self,
        view: &StanzaRef<'_, R>,
        room: &str,
        nick: &Nick<'_>,
        real: Arc<str>,
        id: Option<Box<str>>,
        asks: Asks,
    ) -> Result<(), RoomRefusal> {
        let arena = self
            .context
            .outbound
            .arena()
            .map_err(|_| CopyRefusal::Unavailable)?;
        let copy = groupchat_copy(view, self.service.limits.max_message_bytes.get(), arena)?;
        let (asked, nick) = nick.shared();
        let request = Request {
            id,
            kind: RequestKind::Iq,
            nick: Some(asked),
            real,
            lang: None,
        };
        let forward = Forward {
            nick,
            id: ForwardId::random().map_err(internal)?,
            bare: asks == Asks::Account,
            ping: asks == Asks::Ping,
            request: copy,
        };
        let command = CommandKind::Forward(forward);
        Ok(self.enqueue(room, request, command).await?)
    }

    async fn room_message<R: ArenaRead>(
        &self,
        view: &StanzaRef<'_, R>,
        kind: MessageType,
        address: Address<'_>,
        real: Option<Arc<str>>,
    ) -> Result<(), RoomRefusal> {
        let real = real.ok_or(StanzaErrorCondition::BadRequest)?;
        let id = request_id(view)?;
        let room = match (kind, address) {
            (MessageType::Groupchat, Address::Room(room)) => room,
            (MessageType::Groupchat, _) => return Err(StanzaErrorCondition::BadRequest.into()),
            (MessageType::Chat | MessageType::Normal, Address::Occupant { room, nick }) => {
                return self.private(view, room, &nick, real, id).await;
            }
            (MessageType::Normal, Address::Room(room)) => {
                return self.user_message(view, room, real, id).await;
            }
            _ => return Err(StanzaErrorCondition::ServiceUnavailable.into()),
        };
        let changes_subject = message::changes_subject(view).map_err(internal)?;
        let outbound = self.context.outbound;
        let arena = || outbound.arena().map_err(|_| CopyRefusal::Unavailable);
        let message = groupchat_copy(view, self.service.limits.max_message_bytes.get(), arena()?)?;
        let command = if changes_subject {
            let (mut build, mut scratch) = (arena()?, arena()?);
            let subject = message::retain_subject(view, &mut build, &mut scratch).await?;
            CommandKind::Subject {
                remote: !outbound.is_local_host(domain_of(&real)),
                subject,
                message,
            }
        } else {
            let history = self.history_copy(view, room, id.as_deref()).await?;
            CommandKind::Groupchat { message, history }
        };
        let request = Request {
            id,
            kind: RequestKind::Message,
            nick: None,
            real,
            lang: None,
        };
        Ok(self.enqueue(room, request, command).await?)
    }

    async fn private<R: ArenaRead>(
        &self,
        view: &StanzaRef<'_, R>,
        room: &str,
        nick: &Nick<'_>,
        real: Arc<str>,
        id: Option<Box<str>>,
    ) -> Result<(), RoomRefusal> {
        let arena = self
            .context
            .outbound
            .arena()
            .map_err(|_| CopyRefusal::Unavailable)?;
        let message = groupchat_copy(view, self.service.limits.max_message_bytes.get(), arena)?;
        let (asked, nick) = nick.shared();
        let request = Request {
            id,
            kind: RequestKind::Message,
            nick: Some(asked),
            real,
            lang: None,
        };
        let command = CommandKind::Private { nick, message };
        Ok(self.enqueue(room, request, command).await?)
    }

    /// Queues an invitation request or a decline within the room message limits, and hands any other normal message to
    /// the room to the form path.
    async fn user_message<R: ArenaRead>(
        &self,
        view: &StanzaRef<'_, R>,
        room: &str,
        real: Arc<str>,
        id: Option<Box<str>>,
    ) -> Result<(), RoomRefusal> {
        let outbound = self.context.outbound;
        let Some(message) = invite::parse(view, || outbound.arena())? else {
            return self.submitted(view, room, real, id).await;
        };
        check_limits(view, self.service.limits.max_message_bytes.get())?;
        let command = match message {
            UserMessage::Invite(mut invites) => {
                for invite in &mut invites {
                    invite.local = outbound.is_local_host(domain_of(&invite.to));
                }
                CommandKind::Invite {
                    remote: !outbound.is_local_host(domain_of(&real)),
                    invites,
                }
            }
            UserMessage::Decline { to, reason } => CommandKind::Decline { to, reason },
        };
        let request = Request {
            id,
            kind: RequestKind::Message,
            nick: None,
            real,
            lang: None,
        };
        Ok(self.enqueue(room, request, command).await?)
    }

    /// Queues the decision on a registration request, a voice request or a moderator's decision on one. Any other
    /// normal message to the room is `service-unavailable`.
    async fn submitted<R: ArenaRead>(
        &self,
        view: &StanzaRef<'_, R>,
        room: &str,
        real: Arc<str>,
        id: Option<Box<str>>,
    ) -> Result<(), RoomRefusal> {
        let outbound = self.context.outbound;
        let form = |form_type| submitted_form(view, form_type).map_err(internal);
        let command = if let Some(form) = form(register::REGISTER_FORM_TYPE)? {
            let decision = register::decision(&form, || outbound.arena())?;
            CommandKind::RegisterDecision {
                remote: !outbound.is_local_host(domain_of(&real)),
                local: outbound.is_local_host(domain_of(&decision.jid)),
                decision,
            }
        } else if let Some(form) = form(voice::REQUEST_FORM_TYPE)? {
            CommandKind::Voice(voice::parse(&form, || outbound.arena())?)
        } else {
            return Err(StanzaErrorCondition::ServiceUnavailable.into());
        };
        let request = Request {
            id,
            kind: RequestKind::Message,
            nick: None,
            real,
            lang: None,
        };
        Ok(self.enqueue(room, request, command).await?)
    }

    /// The copy of a groupchat that the room keeps for history. None when the service keeps no history, the message has
    /// no body, or the copy fails, which never stops the reflection. A copy with too many declarations refuses the
    /// message instead.
    async fn history_copy<R: ArenaRead>(
        &self,
        view: &StanzaRef<'_, R>,
        room: &str,
        id: Option<&str>,
    ) -> Result<Option<HistoryCopy>, RoomRefusal> {
        let limits = self.service.limits;
        if limits.max_history_messages == 0 || !message::has_body(view).map_err(internal)? {
            return Ok(None);
        }
        let room_jid = format!("{room}@{}", self.service.domain);
        let outbound = self.context.outbound;
        match message::history_copy(view, &room_jid, id, || outbound.arena()).await {
            Ok(copy) => Ok(Some(copy)),
            Err(error @ RetainError::TooManyDeclarations) => Err(error.into()),
            Err(_) => {
                tracing::debug!(
                    service_domain = self.service.domain(),
                    outcome = "not_kept",
                    "conference message kept out of history"
                );
                Ok(None)
            }
        }
    }

    /// Enqueues without waiting, then answers here a room that does not exist.
    async fn enqueue(
        &self,
        room: &str,
        request: Request,
        kind: CommandKind<A>,
    ) -> Result<(), StanzaErrorCondition> {
        let command = Command {
            real: Arc::clone(&request.real),
            request: Some(request),
            kind,
            charge: None,
        };
        match self.offer(room, command) {
            Ok(()) => Ok(()),
            Err(Refused {
                refusal: Refusal::Absent,
                command,
            }) => {
                self.answer_absent(room, &command).await;
                Ok(())
            }
            Err(_) => Err(StanzaErrorCondition::ResourceConstraint),
        }
    }

    /// Enqueues without waiting or answering. An absent room does not count as a refusal.
    fn offer(&self, room: &str, command: Command<A>) -> Result<(), Refused<A>> {
        let storage = self.context.storage;
        let store = |domain: &Arc<str>| -> Arc<dyn RoomStore> {
            Arc::new(StoredRooms::new(
                storage.clone(),
                Arc::clone(domain),
                Arc::clone(self.forgotten),
            ))
        };
        self.registry
            .enqueue(room, command, self.context.outbound, &store)
            .inspect_err(|refused| {
                let reason = match refused.refusal {
                    Refusal::Absent => return,
                    Refusal::Full => RefusalReason::RoomQueue,
                    Refusal::Exhausted => RefusalReason::RoomLimit,
                    Refusal::Unavailable => RefusalReason::Unavailable,
                };
                self.metrics.command_refused(reason);
            })
    }

    async fn answer_absent(&self, room: &str, command: &Command<A>) {
        let (Some(reply), Some(request)) = (command.kind.missing_reply(), &command.request) else {
            return;
        };
        let outbound = self.context.outbound;
        let Ok(mut arena) = outbound.arena() else {
            return;
        };
        let room_jid: Arc<str> = format!("{room}@{}", self.service.domain).into();
        let Ok(stanza) = absent_reply(&room_jid, reply, request, &mut arena) else {
            return;
        };
        // A lost reply is not an error of the request.
        let _ = outbound
            .route(RoutedStanza::from_parts(stanza, arena))
            .await;
    }

    async fn refuse<R: ArenaRead>(
        &self,
        view: &StanzaRef<'_, R>,
        kind: RequestKind,
        error: StanzaError,
    ) -> Result<(), HandlerError> {
        let outbound = self.context.outbound;
        let mut arena = outbound.arena().map_err(|_| INTERNAL)?;
        let (Some(addressed), Some(sender)) = (
            view.to().map_err(|_| INTERNAL)?,
            view.from().map_err(|_| INTERNAL)?,
        ) else {
            return Ok(());
        };
        let addressed = addressed.clone_in(&mut arena).map_err(|_| INTERNAL)?;
        let sender = sender.clone_in(&mut arena).map_err(|_| INTERNAL)?;
        let spec = ErrorSpec {
            kind,
            id: view.id().map_err(|_| INTERNAL)?,
            error,
            item: None,
        };
        let stanza: Stanza =
            error_stanza(&spec, addressed, sender, &mut arena).map_err(|_| INTERNAL)?;
        let delivered = outbound
            .route(RoutedStanza::from_parts(stanza, arena))
            .await;
        let outcome = if delivered.is_ok() {
            "answered"
        } else {
            "undeliverable"
        };
        match kind {
            RequestKind::Message => tracing::debug!(
                service_domain = self.service.domain(),
                outcome,
                "conference message error sent"
            ),
            RequestKind::Presence { .. } => tracing::debug!(
                service_domain = self.service.domain(),
                outcome,
                "conference presence error sent"
            ),
            RequestKind::Iq => tracing::debug!(
                service_domain = self.service.domain(),
                outcome,
                "conference iq error sent"
            ),
        }
        Ok(())
    }
}

impl<A: ChunkAllocator> Muc<A> {
    /// Restores every stored room of `domain`, skipping each record that does not decode and changing none.
    async fn restore<S: Storage>(&self, domain: &str, storage: &S) -> Result<(), StorageError> {
        let Some((_, registry)) = self.service(domain) else {
            return Ok(());
        };
        let read = storage.begin_read().await?;
        let (mut restored, mut skipped) = (0_usize, 0_usize);
        let mut after: Option<Box<str>> = None;
        loop {
            let page = read
                .muc_rooms_after(domain, after.as_deref(), STORED_PAGE)
                .await
                .map_err(storage_error)?;
            let last = page.len() < STORED_PAGE.get();
            for stored in &page {
                match RoomRecord::decode(&stored.record) {
                    Ok(record) => {
                        let lists =
                            stored_lists(&read, domain, &stored.room, &record.owners).await?;
                        registry.restore(&stored.room, record, lists);
                        restored += 1;
                    }
                    Err(_) => {
                        tracing::warn!(
                            service_domain = domain,
                            room = &*stored.room,
                            outcome = "undecodable",
                            "stored room skipped"
                        );
                        skipped += 1;
                    }
                }
            }
            after = page.into_iter().last().map(|stored| stored.room);
            if last {
                break;
            }
        }
        tracing::info!(
            service_domain = domain,
            restored,
            skipped,
            "stored rooms restored"
        );
        Ok(())
    }
}

/// The stored admins, members and bans of `room`, within what any configuration lets one room hold. Skips an entry
/// that cannot be read or that names an owner, and stops at the first entry past either bound.
async fn stored_lists<R: MucRoomReads>(
    read: &R,
    domain: &str,
    room: &str,
    owners: &[RecordOwner],
) -> Result<Vec<StoredAffiliation>, StorageError> {
    let mut lists = Vec::new();
    let (mut bytes, mut skipped, mut cut) = (0_usize, 0_usize, false);
    let mut after: Option<Box<str>> = None;
    'pages: loop {
        let page = read
            .muc_affiliations_after(domain, room, after.as_deref(), STORED_PAGE)
            .await
            .map_err(storage_error)?;
        let last = page.len() < STORED_PAGE.get();
        for stored in &page {
            let Some(entry) = StoredAffiliation::decode(&stored.jid, &stored.value)
                .filter(|entry| !owners.iter().any(|owner| *owner.jid == *entry.jid))
            else {
                skipped += 1;
                continue;
            };
            if lists.len() == MAX_AFFILIATIONS_PER_ROOM
                || bytes + entry.bytes() > MAX_STORED_AFFILIATION_BYTES
            {
                cut = true;
                break 'pages;
            }
            bytes += entry.bytes();
            lists.push(entry);
        }
        after = page.into_iter().last().map(|stored| stored.jid);
        if last {
            break;
        }
    }
    if skipped > 0 {
        tracing::warn!(
            service_domain = domain,
            room,
            skipped,
            outcome = "undecodable",
            "stored affiliations skipped"
        );
    }
    if cut {
        tracing::warn!(
            service_domain = domain,
            room,
            kept = lists.len(),
            outcome = "over_limit",
            "stored affiliations cut"
        );
    }
    Ok(lists)
}

impl<A: ChunkAllocator, S: Storage> ServiceHandler<A, S> for Muc<A> {
    fn start<'a>(
        &'a self,
        domain: &'a str,
        storage: &'a S,
    ) -> ExtensionFuture<'a, Result<(), StorageError>> {
        Box::pin(self.restore(domain, storage))
    }

    fn route<'a>(
        &'a self,
        stanza: RoutedStanza<A>,
        context: ServiceContext<'a, A, S>,
    ) -> ExtensionFuture<'a, Result<(), HandlerError>> {
        Box::pin(async move {
            let Some((service, registry)) = self.service(context.domain) else {
                return Err(StanzaErrorCondition::ServiceUnavailable.into());
            };
            Call {
                service,
                registry,
                forgotten: &self.forgotten,
                metrics: &self.metrics,
                context: &context,
            }
            .handle(&stanza)
            .await
        })
    }

    fn answering_address(&self, to: JidRef<'_>) -> Option<String> {
        let Address::Occupant { nick, .. } = classify(to) else {
            return None;
        };
        nick.adapted()
            .map(|nick| format!("{}/{nick}", to.bare().as_str()))
    }

    fn rooms<'a>(
        &'a self,
        domain: &'a str,
        storage: &'a S,
        after: Option<&'a str>,
        limit: NonZeroUsize,
    ) -> Option<ExtensionFuture<'a, Result<Vec<ServiceRoom>, StorageError>>> {
        let (_, registry) = self.service(domain)?;
        Some(Box::pin(operator_rooms(
            registry, domain, storage, after, limit,
        )))
    }

    fn destroy_room<'a>(
        &'a self,
        domain: &'a str,
        storage: &'a S,
        room: &'a str,
        reason: Option<&'a str>,
    ) -> Option<ExtensionFuture<'a, Result<RoomDestruction, StorageError>>> {
        let (_, registry) = self.service(domain)?;
        Some(Box::pin(operator_destroy(
            registry,
            storage,
            &self.forgotten,
            room,
            reason,
        )))
    }

    fn collector(&self) -> Option<Box<dyn Collector>> {
        Some(Box::new(MucCollector(Arc::clone(&self.metrics))))
    }

    fn close(&self) -> ExtensionFuture<'_, ()> {
        let mut closing = Vec::new();
        for (service, registry) in self.services.iter().zip(&self.registries) {
            let rooms = registry.close();
            tracing::info!(
                service_domain = service.domain(),
                rooms = rooms.len(),
                "conference rooms closing"
            );
            closing.extend(rooms);
        }
        Box::pin(async move {
            for room in closing {
                room.recv().await.ok();
            }
        })
    }
}
