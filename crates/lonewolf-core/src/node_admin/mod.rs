// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroUsize;
use std::sync::Arc;

use async_channel::{Receiver, Sender};
use futures_channel::oneshot;
use lonewolf_admin::{EventingNode, EventingNodes, NodeDeleted, NodePage, NodesError, NodesFuture};
use lonewolf_extension::delivery::{Failure, FailureKind, HandlerError};
use lonewolf_extension::pep::{StoredNode, delete_stored_node, stored_nodes};
use lonewolf_extension::pubsub::AccessModel;
use lonewolf_storage::account::{AccountError, AccountKey, AccountReads};
use lonewolf_storage::{RedbStorage, Storage, StorageError, WriteTransaction};
use lonewolf_util::arena::ChunkAllocator;

use crate::delivery::{RouterDelivery, report_failure};
use crate::router::RouterHandle;

const QUEUE_CAPACITY: usize = 16;

pub(crate) enum NodeRequest {
    List {
        account: AccountKey,
        after: Option<Box<str>>,
        limit: NonZeroUsize,
        done: oneshot::Sender<Result<Option<NodePage>, NodesError>>,
    },
    Delete {
        account: AccountKey,
        node: Box<str>,
        done: oneshot::Sender<Result<NodeDeleted, NodesError>>,
    },
}

/// Once the queue accepts a request, the request runs to its end even if the caller drops its future.
pub(crate) struct NodeAdmin {
    requests: Sender<NodeRequest>,
}

pub(crate) fn channel() -> (Arc<NodeAdmin>, Receiver<NodeRequest>) {
    let (requests, receiver) = async_channel::bounded(QUEUE_CAPACITY);
    (Arc::new(NodeAdmin { requests }), receiver)
}

impl NodeAdmin {
    async fn submit<T>(
        &self,
        request: NodeRequest,
        completed: oneshot::Receiver<Result<T, NodesError>>,
    ) -> Result<T, NodesError> {
        self.requests
            .send(request)
            .await
            .map_err(|_| nodes_error("node administration is not running"))?;
        completed
            .await
            .map_err(|_| nodes_error("node request was interrupted"))?
    }
}

impl EventingNodes for NodeAdmin {
    fn nodes<'a>(
        &'a self,
        account: &'a AccountKey,
        after: Option<&'a str>,
        limit: NonZeroUsize,
    ) -> NodesFuture<'a, Option<NodePage>> {
        Box::pin(async move {
            let (done, completed) = oneshot::channel();
            let request = NodeRequest::List {
                account: account.clone(),
                after: after.map(Box::from),
                limit,
                done,
            };
            self.submit(request, completed).await
        })
    }

    fn delete<'a>(
        &'a self,
        account: &'a AccountKey,
        node: &'a str,
    ) -> NodesFuture<'a, NodeDeleted> {
        Box::pin(async move {
            let (done, completed) = oneshot::channel();
            let request = NodeRequest::Delete {
                account: account.clone(),
                node: Box::from(node),
                done,
            };
            self.submit(request, completed).await
        })
    }
}

pub(crate) async fn run<A: ChunkAllocator + Clone>(
    requests: Receiver<NodeRequest>,
    storage: &RedbStorage,
    router: &RouterHandle<A>,
    allocator: &A,
) {
    while let Ok(request) = requests.recv().await {
        match request {
            NodeRequest::List {
                account,
                after,
                limit,
                done,
            } => {
                let page = list(&account, after.as_deref(), limit, storage, router).await;
                let _ = done.send(page);
            }
            NodeRequest::Delete {
                account,
                node,
                done,
            } => {
                let outcome = delete(&account, &node, storage, router, allocator).await;
                let _ = done.send(outcome);
            }
        }
    }
}

async fn list<A: ChunkAllocator + Clone>(
    account: &AccountKey,
    after: Option<&str>,
    limit: NonZeroUsize,
    storage: &RedbStorage,
    router: &RouterHandle<A>,
) -> Result<Option<NodePage>, NodesError> {
    let read = storage
        .begin_read()
        .await
        .map_err(storage_error("node_list_begin"))?;
    if !account_exists(&read, account).await? {
        return Ok(None);
    }
    let nodes = stored_nodes(&read, account, after, limit)
        .await
        .map_err(storage_error("node_list_read"))?;
    Ok(Some(NodePage {
        configured: router.account_nodes(account.domain()).is_some(),
        nodes: nodes.into_iter().map(eventing_node).collect(),
    }))
}

/// A failure to tell others does not fail a committed deletion.
async fn delete<A: ChunkAllocator + Clone>(
    account: &AccountKey,
    node: &str,
    storage: &RedbStorage,
    router: &RouterHandle<A>,
    allocator: &A,
) -> Result<NodeDeleted, NodesError> {
    let mut transaction = storage
        .begin_write()
        .await
        .map_err(storage_error("node_deletion_begin"))?;
    if !account_exists(&transaction, account).await? {
        return Ok(NodeDeleted::AccountNotFound);
    }
    if let Some(nodes) = router.account_nodes(account.domain()) {
        let delivery = RouterDelivery::new(router, storage, allocator, None);
        let Some(effects) = nodes
            .delete_node(account, node, &mut transaction, &delivery, &delivery)
            .await
            .map_err(handler_error)?
        else {
            return Ok(NodeDeleted::NodeNotFound);
        };
        let ((), mut ticket) = router
            .order()
            .fix(effects.accounts, transaction.commit())
            .await
            .map_err(storage_error("node_deletion_commit"))?;
        log_deletion(account, node);
        ticket.turn().await;
        if (effects.deliver)(&delivery).await.is_err() {
            report_failure(
                Failure {
                    kind: FailureKind::Delivery,
                    operation: "operator_node_deletion_effects",
                },
                account,
            );
        }
    } else {
        if !delete_stored_node(&mut transaction, account, node)
            .await
            .map_err(storage_error("node_deletion_write"))?
        {
            return Ok(NodeDeleted::NodeNotFound);
        }
        transaction
            .commit()
            .await
            .map_err(storage_error("node_deletion_commit"))?;
        log_deletion(account, node);
    }
    Ok(NodeDeleted::Done)
}

async fn account_exists(
    transaction: &impl AccountReads,
    account: &AccountKey,
) -> Result<bool, NodesError> {
    match transaction.account(account).await {
        Ok(account) => Ok(account.is_some()),
        Err(AccountError::Storage(error)) => Err(storage_error("node_account_read")(error)),
        Err(error) => Err(NodesError::Other(Box::new(error))),
    }
}

/// The client chose the name of the node, so it is escaped. The admin API bounds its length.
fn log_deletion(account: &AccountKey, node: &str) {
    tracing::info!(account_jid = ?account.as_str(), ?node, "operator deleted a node");
}

fn eventing_node(stored: StoredNode) -> EventingNode {
    let StoredNode {
        node,
        access,
        items,
        bytes,
    } = stored;
    EventingNode {
        node,
        access_model: access.map(AccessModel::value),
        items,
        bytes,
    }
}

fn handler_error(error: HandlerError) -> NodesError {
    match error.failure() {
        Some(Failure {
            kind: FailureKind::Storage(kind),
            operation,
        }) => storage_error(operation)(StorageError::new(kind)),
        _ => nodes_error("personal eventing could not delete the node"),
    }
}

fn storage_error(operation: &'static str) -> impl FnOnce(StorageError) -> NodesError {
    move |error| NodesError::Storage { error, operation }
}

fn nodes_error(message: &'static str) -> NodesError {
    NodesError::Other(Box::from(message))
}

#[cfg(test)]
mod tests;
