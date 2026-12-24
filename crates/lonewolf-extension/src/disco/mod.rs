// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use lonewolf_storage::Storage;
use lonewolf_storage::account::AccountKey;
use lonewolf_util::arena::{Arena, ArenaRead, ChunkAllocator};
use lonewolf_xmpp::stanza::{
    BuildError, Element, ElementRef, StanzaErrorCondition, StanzaErrorText, rsm,
};

use crate::delivery::{BoundResource, Failure, FailureKind, HandlerError};
use crate::discovery::{
    AccountNodes, AccountNodesSlot, DiscoScope, Discovery, INFO_NAMESPACE, ITEMS_NAMESPACE,
    Identity, NodeAnswer, Query, QueryKind, info_in, item_in, items_in,
};
use crate::iq::{
    IqError, IqFuture, IqHandler, IqReply, IqRequest, IqRequestType, IqRoute, IqScope, Requester,
};
use crate::{Effects, Extension, RegistrationError, Slots};

pub const NAME: &str = "disco";

const SERVER_INFO: IqRoute = IqRoute {
    scope: IqScope::Server,
    kind: IqRequestType::Get,
    namespace: INFO_NAMESPACE,
    name: "query",
};
const SERVER_ITEMS: IqRoute = IqRoute {
    namespace: ITEMS_NAMESPACE,
    ..SERVER_INFO
};
const ACCOUNT_INFO: IqRoute = IqRoute {
    scope: IqScope::Account,
    ..SERVER_INFO
};
const ACCOUNT_ITEMS: IqRoute = IqRoute {
    scope: IqScope::Account,
    ..SERVER_ITEMS
};
const ACCOUNT_IDENTITY: Identity = Identity {
    category: "account",
    kind: "registered",
    name: None,
};
const SERVER_IDENTITY: Identity = Identity {
    category: "server",
    kind: "im",
    name: None,
};

#[derive(Default)]
pub struct Disco;

/// Answers for the accounts of one host, together with the extension that keeps nodes for them.
struct AccountDisco<A: ChunkAllocator, S: Storage> {
    nodes: AccountNodesSlot<A, S>,
}

impl<A: ChunkAllocator, S: Storage> Extension<A, S> for Disco {
    fn name(&self) -> &'static str {
        NAME
    }

    fn register(
        self: Arc<Self>,
        _host: &str,
        slots: &mut Slots<'_, A, S>,
    ) -> Result<(), RegistrationError> {
        slots.iq(SERVER_INFO, self.clone())?;
        slots.iq(SERVER_ITEMS, self)?;
        let accounts = Arc::new(AccountDisco {
            nodes: slots.account_nodes_slot(),
        });
        slots.iq(ACCOUNT_INFO, accounts.clone())?;
        slots.iq(ACCOUNT_ITEMS, accounts)?;
        slots.disco_identity(DiscoScope::Account, ACCOUNT_IDENTITY);
        slots.disco_feature(DiscoScope::Account, INFO_NAMESPACE);
        slots.disco_feature(DiscoScope::Account, ITEMS_NAMESPACE);
        slots.disco_identity(DiscoScope::Server, SERVER_IDENTITY);
        slots.disco_feature(DiscoScope::Server, INFO_NAMESPACE);
        slots.disco_feature(DiscoScope::Server, ITEMS_NAMESPACE);
        Ok(())
    }
}

impl<A: ChunkAllocator, S: Storage> IqHandler<A, S> for AccountDisco<A, S> {
    fn get<'a>(
        &'a self,
        request: IqRequest<'a, A>,
        transaction: &'a S::Read,
        response: &'a mut Arena<A>,
    ) -> IqFuture<'a, A> {
        let nodes = self.nodes.get().map(|nodes| &**nodes);
        Box::pin(answer(request, nodes, transaction, response))
    }

    fn get_missing_account(
        &self,
        request: IqRequest<'_, A>,
        response: &mut Arena<A>,
    ) -> Result<Option<Element>, IqError> {
        IqHandler::<A, S>::get_missing_account(&Disco, request, response)
    }
}

impl<A: ChunkAllocator, S: Storage> IqHandler<A, S> for Disco {
    fn get<'a>(
        &'a self,
        request: IqRequest<'a, A>,
        transaction: &'a S::Read,
        response: &'a mut Arena<A>,
    ) -> IqFuture<'a, A> {
        Box::pin(answer::<A, S>(request, None, transaction, response))
    }

    fn get_missing_account(
        &self,
        request: IqRequest<'_, A>,
        response: &mut Arena<A>,
    ) -> Result<Option<Element>, IqError> {
        let query = parse(request.payload)?;
        let result: Result<_, HandlerError> =
            match account_answer(query.kind, Requester::Other, query.node) {
                AccountAnswer::ServiceUnavailable => {
                    Err(StanzaErrorCondition::ServiceUnavailable.into())
                }
                AccountAnswer::EmptyItems => items_in(query.node, &[], response)
                    .map(Some)
                    .map_err(|_| StanzaErrorCondition::ResourceConstraint.into()),
                _ => Err(StanzaErrorCondition::InternalServerError.into()),
            };
        if result.is_ok()
            || matches!(
                result,
                Err(HandlerError::Stanza(
                    StanzaErrorCondition::ServiceUnavailable
                ))
            )
        {
            match query.kind {
                QueryKind::Info => tracing::debug!(
                    operation = "disco_info",
                    scope = "account",
                    outcome = "missing",
                    "discovery query answered"
                ),
                QueryKind::Items => tracing::debug!(
                    operation = "disco_items",
                    scope = "account",
                    outcome = "missing",
                    item_count = 0,
                    "discovery query answered"
                ),
            }
        }
        result.map_err(Into::into)
    }
}

async fn answer<A: ChunkAllocator, S: Storage>(
    request: IqRequest<'_, A>,
    nodes: Option<&dyn AccountNodes<A, S>>,
    transaction: &S::Read,
    response: &mut Arena<A>,
) -> Result<IqReply<A>, IqError> {
    let payload = if request.target.localpart().is_none() {
        server_payload(request, response)?
    } else {
        account_payload(request, nodes, transaction, response).await?
    };
    Ok(IqReply::new(Some(payload), Effects::none()))
}

fn parse<R: ArenaRead>(payload: ElementRef<'_, R>) -> Result<Query<'_>, HandlerError> {
    Query::parse(payload)
        .map_err(|_| StanzaErrorCondition::InternalServerError)?
        .ok_or(HandlerError::described(
            StanzaErrorCondition::BadRequest,
            StanzaErrorText::Static(
                "Discovery requires a query element in the disco#info or disco#items namespace.",
            ),
        ))
}

fn server_payload<A: ChunkAllocator>(
    request: IqRequest<'_, A>,
    response: &mut Arena<A>,
) -> Result<Element, IqError> {
    let query = parse(request.payload)?;
    let result = answer_server(query, request.discovery, response);
    let outcome = if query.node.is_some() {
        "unknown_node"
    } else {
        "answered"
    };
    if result.is_ok() || matches!(result, Err(StanzaErrorCondition::ItemNotFound)) {
        match query.kind {
            QueryKind::Info => tracing::debug!(
                operation = "disco_info",
                scope = "server",
                outcome,
                "discovery query answered"
            ),
            QueryKind::Items => tracing::debug!(
                operation = "disco_items",
                scope = "server",
                outcome,
                item_count = if query.node.is_none() {
                    request.discovery.services().len()
                } else {
                    0
                },
                "discovery query answered"
            ),
        }
    }
    Ok(result?)
}

async fn account_payload<A: ChunkAllocator, S: Storage>(
    request: IqRequest<'_, A>,
    nodes: Option<&dyn AccountNodes<A, S>>,
    transaction: &S::Read,
    response: &mut Arena<A>,
) -> Result<Element, IqError> {
    let paging = rsm::Request::parse(&request.payload);
    let query = parse(request.payload)?;
    let requester = request
        .requester
        .ok_or(StanzaErrorCondition::InternalServerError)?;
    let account = request.target;
    let key =
        AccountKey::try_from(account).map_err(|_| StanzaErrorCondition::InternalServerError)?;
    if let Some(nodes) = nodes.filter(|_| query.node.is_some()) {
        let found = nodes
            .node(&key, request.sender, query, paging, transaction, response)
            .await?;
        if let NodeAnswer::Found(payload) = found {
            tracing::debug!(
                operation = match query.kind {
                    QueryKind::Info => "disco_info",
                    QueryKind::Items => "disco_items",
                },
                scope = "node",
                outcome = "answered",
                owner_jid = ?account.as_str(),
                "discovery query answered"
            );
            return Ok(payload);
        }
    }
    let answer = account_answer(query.kind, requester, query.node);
    let mut items = Vec::new();
    let result: Result<_, HandlerError> = match answer {
        AccountAnswer::ServiceUnavailable => Err(StanzaErrorCondition::ServiceUnavailable.into()),
        AccountAnswer::ItemNotFound => Err(StanzaErrorCondition::ItemNotFound.into()),
        AccountAnswer::EmptyItems => {
            if let Some(nodes) = nodes.filter(|_| query.node.is_none()) {
                nodes
                    .list(&key, request.sender, transaction, response, &mut items)
                    .await?;
            }
            items_in(query.node, &items, response)
                .map_err(|_| StanzaErrorCondition::ResourceConstraint.into())
        }
        AccountAnswer::Info => info_in(
            None,
            request.discovery.identities(DiscoScope::Account),
            request.discovery.features(DiscoScope::Account),
            response,
        )
        .map_err(|_| StanzaErrorCondition::ResourceConstraint.into()),
        AccountAnswer::Resources => {
            let resources =
                request
                    .sessions
                    .resources(&key)
                    .await
                    .map_err(|_| HandlerError::Internal {
                        condition: StanzaErrorCondition::InternalServerError,
                        failure: Failure {
                            kind: FailureKind::Delivery,
                            operation: "disco_items_resources",
                        },
                    })?;
            items = resource_items(account.as_str(), requester, &resources, response)
                .map_err(|_| StanzaErrorCondition::ResourceConstraint)?;
            if let Some(nodes) = nodes {
                nodes
                    .list(&key, request.sender, transaction, response, &mut items)
                    .await?;
            }
            items_in(None, &items, response)
                .map_err(|_| StanzaErrorCondition::ResourceConstraint.into())
        }
    };
    if result.is_ok()
        || matches!(
            result,
            Err(HandlerError::Stanza(
                StanzaErrorCondition::ServiceUnavailable | StanzaErrorCondition::ItemNotFound
            ))
        )
    {
        let outcome = match answer {
            AccountAnswer::EmptyItems if !items.is_empty() => "answered",
            AccountAnswer::ServiceUnavailable | AccountAnswer::EmptyItems => "hidden",
            AccountAnswer::ItemNotFound => "unknown_node",
            AccountAnswer::Info | AccountAnswer::Resources => "answered",
        };
        match query.kind {
            QueryKind::Info => tracing::debug!(
                operation = "disco_info",
                scope = "account",
                outcome,
                owner_jid = ?account.as_str(),
                "discovery query answered"
            ),
            QueryKind::Items => tracing::debug!(
                operation = "disco_items",
                scope = "account",
                outcome,
                item_count = items.len(),
                owner_jid = ?account.as_str(),
                "discovery query answered"
            ),
        }
    }
    Ok(result?)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum AccountAnswer {
    ServiceUnavailable,
    EmptyItems,
    ItemNotFound,
    Info,
    Resources,
}

fn account_answer(kind: QueryKind, requester: Requester, node: Option<&str>) -> AccountAnswer {
    let authorized = matches!(requester, Requester::Owner | Requester::PresenceAuthorized);
    match (kind, authorized, node) {
        (QueryKind::Info, false, _) => AccountAnswer::ServiceUnavailable,
        (QueryKind::Items, false, _) => AccountAnswer::EmptyItems,
        (_, true, Some(_)) => AccountAnswer::ItemNotFound,
        (QueryKind::Info, true, None) => AccountAnswer::Info,
        (QueryKind::Items, true, None) => AccountAnswer::Resources,
    }
}

fn resource_items<A: ChunkAllocator>(
    account: &str,
    requester: Requester,
    resources: &[BoundResource],
    response: &mut Arena<A>,
) -> Result<Vec<Element>, BuildError> {
    let mut jid = String::new();
    let mut items = Vec::with_capacity(resources.len());
    for resource in resources {
        if requester != Requester::Owner && !resource.available {
            continue;
        }
        jid.clear();
        jid.push_str(account);
        jid.push('/');
        jid.push_str(&resource.resource);
        items.push(item_in(&jid, None, None, response)?);
    }
    Ok(items)
}

fn answer_server<A: ChunkAllocator>(
    query: Query<'_>,
    discovery: &Discovery,
    response: &mut Arena<A>,
) -> Result<Element, StanzaErrorCondition> {
    if query.node.is_some() {
        return Err(StanzaErrorCondition::ItemNotFound);
    }
    let built = match query.kind {
        QueryKind::Info => info_in(
            None,
            discovery.identities(DiscoScope::Server),
            discovery.features(DiscoScope::Server),
            response,
        ),
        QueryKind::Items => {
            let mut items = Vec::with_capacity(discovery.services().len());
            for domain in discovery.services() {
                items.push(
                    item_in(domain, None, None, response)
                        .map_err(|_| StanzaErrorCondition::ResourceConstraint)?,
                );
            }
            items_in(None, &items, response)
        }
    };
    built.map_err(|_| StanzaErrorCondition::ResourceConstraint)
}

#[cfg(test)]
mod tests;
