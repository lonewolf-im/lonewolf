// SPDX-License-Identifier: Apache-2.0

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use async_channel::{Receiver, Sender};
use futures_channel::oneshot;
use lonewolf_admin::{AccountDeleter, DeleterError};
use lonewolf_storage::account::{AccountError, AccountKey, AccountWrites};
use lonewolf_storage::blocking::BlockingWrites;
use lonewolf_storage::bookmarks::{BookmarkError, BookmarkWrites};
use lonewolf_storage::offline::{OfflineError, OfflineWrites};
use lonewolf_storage::private::{PrivateXmlError, PrivateXmlWrites};
use lonewolf_storage::pubsub::{PubsubError, PubsubWrites};
use lonewolf_storage::vcard::{VCardError, VCardWrites};
use lonewolf_storage::{RedbStorage, Storage, WriteTransaction};
use lonewolf_util::arena::ChunkAllocator;

use crate::delivery::{RouterDelivery, report_failure, report_handler_failure};
use crate::router::RouterHandle;
use lonewolf_extension::account::AccountHandler;
use lonewolf_extension::delivery::{Failure, FailureKind};
use lonewolf_extension::{Deliver, RegisteredHandler};

const QUEUE_CAPACITY: usize = 16;

pub(crate) struct DeletionRequest {
    account: AccountKey,
    done: oneshot::Sender<Result<bool, DeleterError>>,
}

/// Deletion completes after commit, notifications, and session retirement.
pub(crate) struct AccountDeletion {
    requests: Sender<DeletionRequest>,
}

pub(crate) fn channel() -> (Arc<AccountDeletion>, Receiver<DeletionRequest>) {
    let (requests, receiver) = async_channel::bounded(QUEUE_CAPACITY);
    (Arc::new(AccountDeletion { requests }), receiver)
}

impl AccountDeleter for AccountDeletion {
    fn delete<'a>(
        &'a self,
        account: &'a AccountKey,
    ) -> Pin<Box<dyn Future<Output = Result<bool, DeleterError>> + Send + 'a>> {
        Box::pin(async move {
            let (done, completed) = oneshot::channel();
            self.requests
                .send(DeletionRequest {
                    account: account.clone(),
                    done,
                })
                .await
                .map_err(|_| deleter_error("account deletion is not running"))?;
            completed
                .await
                .map_err(|_| deleter_error("account deletion was interrupted"))?
        })
    }
}

pub(crate) async fn run<A: ChunkAllocator + Clone>(
    requests: Receiver<DeletionRequest>,
    storage: &RedbStorage,
    router: &RouterHandle<A>,
    allocator: &A,
) {
    while let Ok(request) = requests.recv().await {
        let result = delete(&request.account, storage, router, allocator).await;
        let _ = request.done.send(result);
    }
}

/// Notification and retirement failures do not fail a committed deletion.
async fn delete<A: ChunkAllocator + Clone>(
    account: &AccountKey,
    storage: &RedbStorage,
    router: &RouterHandle<A>,
    allocator: &A,
) -> Result<bool, DeleterError> {
    let handlers = router.account_handlers(account.domain());
    let delivery = RouterDelivery::new(router, storage, allocator, None);
    let mut transaction = storage.begin_write().await?;
    let before = Arc::new(storage.begin_read().await?);
    let existed = match transaction.delete_account(account).await {
        Ok(()) => true,
        Err(AccountError::NotFound) => false,
        Err(error) => return Err(error.into()),
    };
    let deliveries = forget(handlers, &mut transaction, account, &before, &delivery).await?;
    let late_deliveries = forget(
        router.every_host_account_handlers(),
        &mut transaction,
        account,
        &before,
        &delivery,
    )
    .await?;
    transaction
        .clear_offline_messages(account)
        .await
        .map_err(|error| match error {
            OfflineError::Storage(error) => DeleterError::from(error),
            error => DeleterError::Other(Box::new(error)),
        })?;
    transaction
        .delete_vcard(account)
        .await
        .map_err(|error| match error {
            VCardError::Storage(error) => DeleterError::from(error),
            error => DeleterError::Other(Box::new(error)),
        })?;
    transaction
        .clear_private_xml(account)
        .await
        .map_err(|error| match error {
            PrivateXmlError::Storage(error) => DeleterError::from(error),
            error => DeleterError::Other(Box::new(error)),
        })?;
    clear_pubsub(&mut transaction, account)
        .await
        .map_err(|error| match error {
            PubsubError::Storage(error) => DeleterError::from(error),
            error => DeleterError::Other(Box::new(error)),
        })?;
    transaction
        .clear_bookmark_marks(account)
        .await
        .map_err(|BookmarkError::Storage(error)| DeleterError::from(error))?;
    transaction.delete_blocklist(account).await?;
    let ((), mut ticket) = router.order().fix_all(transaction.commit()).await?;
    tracing::info!(
        operation = "cleanup",
        outcome = "committed",
        owner_jid = ?account.as_str(),
        "offline account state cleared"
    );
    ticket.turn().await;
    let delivery = delivery.with_presence_snapshot(router.has_explicit_policy().then_some(before));
    run_deliveries(deliveries, &delivery, account).await;
    // Retire sessions after commit so disconnect finds no remaining audience.
    if let Err(error) = router.retire_account(account).await {
        tracing::error!(error = ?error, "account session termination failed");
    }
    run_deliveries(late_deliveries, &delivery, account).await;
    drop(ticket);
    Ok(existed)
}

async fn clear_pubsub<W: PubsubWrites>(
    transaction: &mut W,
    account: &AccountKey,
) -> Result<(), PubsubError> {
    transaction.clear_pubsub_service(account.as_str()).await?;
    transaction.clear_pubsub_subscriber(account.as_str()).await
}

type Deliveries<A> = Vec<(&'static str, Deliver<A>)>;

async fn forget<A: ChunkAllocator + Clone>(
    handlers: &[RegisteredHandler<&'static str, dyn AccountHandler<A, RedbStorage>>],
    transaction: &mut <RedbStorage as Storage>::Write,
    account: &AccountKey,
    before: &Arc<<RedbStorage as Storage>::Read>,
    delivery: &RouterDelivery<A>,
) -> Result<Deliveries<A>, DeleterError> {
    let mut deliveries = Vec::with_capacity(handlers.len());
    for (name, handler) in handlers {
        let effects = handler
            .forget_account(transaction, account, Arc::clone(before), delivery)
            .await
            .map_err(|error| {
                if error.failure().is_some() {
                    report_handler_failure(&error, account);
                } else {
                    tracing::error!(
                        extension = name,
                        condition = ?error.condition(),
                        "account deletion aborted"
                    );
                }
                deleter_error("an extension could not forget the account")
            })?;
        deliveries.push((*name, effects));
    }
    Ok(deliveries)
}

async fn run_deliveries<A: ChunkAllocator + Clone>(
    deliveries: Deliveries<A>,
    delivery: &RouterDelivery<A>,
    account: &AccountKey,
) {
    for (_extension, deliver) in deliveries {
        if deliver(delivery).await.is_err() {
            report_failure(
                Failure {
                    kind: FailureKind::Delivery,
                    operation: "account_deletion_effects",
                },
                account,
            );
        }
    }
}

fn deleter_error(message: &'static str) -> DeleterError {
    DeleterError::Other(Box::from(message))
}

#[cfg(test)]
mod tests;
