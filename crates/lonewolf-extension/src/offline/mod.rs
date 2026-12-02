// SPDX-License-Identifier: Apache-2.0

mod xml;

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::num::NonZeroU32;
use std::sync::Arc;

use lonewolf_storage::Storage;
use lonewolf_storage::account::AccountKey;
use lonewolf_storage::offline::{
    OfflineError, OfflinePage, OfflineReads, OfflineSequence, OfflineWrites,
};
use lonewolf_util::arena::{Arena, ChunkAllocator};
use lonewolf_xmpp::stanza::{MessageType, StanzaErrorCondition, StanzaType};
use serde::Deserialize;

use crate::account::AccountHandler;
use crate::delivery::{Failure, FailureKind, HandlerError, HostLookup};
use crate::message::{
    Backlog, MessageHandler, PreparedMessage, StoreFuture, StoreOutcome, UndeliverableMessage,
};
use crate::presence::PresenceFuture;
use crate::{
    Effects, Extension, ExtensionFactory, ExtensionFuture, HostOptions, OptionsError,
    REPLAY_PAGE_BYTES, RegistrationError, Slots,
};

pub const NAME: &str = "offline";
pub const DISCO_FEATURE: &str = "msgoffline";
const DEFAULT_MAX_MESSAGES_PER_ACCOUNT: NonZeroU32 = NonZeroU32::new(100).unwrap();

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct OfflineLimits {
    pub max_messages_per_account: NonZeroU32,
}

impl Default for OfflineLimits {
    fn default() -> Self {
        Self {
            max_messages_per_account: DEFAULT_MAX_MESSAGES_PER_ACCOUNT,
        }
    }
}

pub struct OfflineFactory;

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
struct OfflineOptions {
    max_messages_per_account: NonZeroU32,
}

impl Default for OfflineOptions {
    fn default() -> Self {
        Self {
            max_messages_per_account: OfflineLimits::default().max_messages_per_account,
        }
    }
}

impl<A: ChunkAllocator, S: Storage> ExtensionFactory<A, S> for OfflineFactory {
    fn name(&self) -> &'static str {
        NAME
    }

    fn build(&self, hosts: &[HostOptions<'_>]) -> Result<Arc<dyn Extension<A, S>>, OptionsError> {
        let mut limits = BTreeMap::new();
        for host in hosts {
            if let Some(options) = host.parse::<OfflineOptions>()? {
                limits.insert(
                    host.domain.into(),
                    OfflineLimits {
                        max_messages_per_account: options.max_messages_per_account,
                    },
                );
            }
        }
        Ok(Arc::new(Offline::new(limits)))
    }
}

pub struct Offline {
    limits: BTreeMap<Box<str>, OfflineLimits>,
}

impl Offline {
    /// Hosts without a limits entry use the default.
    pub fn new(limits: BTreeMap<Box<str>, OfflineLimits>) -> Self {
        Self { limits }
    }
}

impl<A: ChunkAllocator, S: Storage> Extension<A, S> for Offline {
    fn name(&self) -> &'static str {
        NAME
    }

    fn register(
        self: Arc<Self>,
        _host: &str,
        slots: &mut Slots<'_, A, S>,
    ) -> Result<(), RegistrationError> {
        slots.disco_feature(crate::discovery::DiscoScope::Server, DISCO_FEATURE);
        slots.account(self.clone());
        slots.offline(self)
    }
}

impl<A: ChunkAllocator, S: Storage> AccountHandler<A, S> for Offline {
    fn forget_account<'a>(
        &'a self,
        transaction: &'a mut S::Write,
        account: &'a AccountKey,
        _before: Arc<S::Read>,
        _hosts: &'a dyn HostLookup,
    ) -> ExtensionFuture<'a, Result<crate::Deliver<A>, HandlerError>> {
        Box::pin(async move {
            transaction
                .clear_offline_messages(account)
                .await
                .map_err(|error| offline_error(error, "offline_clear"))?;
            Ok(Effects::none().deliver)
        })
    }
}

impl<A: ChunkAllocator, S: Storage> MessageHandler<A, S> for Offline {
    fn prepare(
        &self,
        message: &UndeliverableMessage<'_, A>,
        scratch: &mut Arena<A>,
    ) -> Result<Option<PreparedMessage>, HandlerError> {
        let view = message
            .stanza
            .resolve()
            .map_err(|_| StanzaErrorCondition::InternalServerError)?;
        if !matches!(
            view.stanza_type(),
            StanzaType::Message(MessageType::Normal | MessageType::Chat)
        ) || xml::chat_state_only(&view)?
        {
            return Ok(None);
        }
        let (stored_at, xml) = xml::stamped(message, scratch)?;
        Ok(Some(PreparedMessage { stored_at, xml }))
    }

    fn store<'a>(
        &'a self,
        message: UndeliverableMessage<'a, A>,
        transaction: &'a mut S::Write,
        scratch: &'a mut Arena<A>,
    ) -> StoreFuture<'a> {
        Box::pin(async move {
            let view = message
                .stanza
                .resolve()
                .map_err(|_| StanzaErrorCondition::InternalServerError)?;
            if !matches!(
                view.stanza_type(),
                StanzaType::Message(MessageType::Normal | MessageType::Chat)
            ) {
                tracing::info!(
                    operation = "store",
                    outcome = "rejected",
                    reason = "unsupported_type",
                    recipient_jid = ?message.recipient.as_str(),
                    "offline message policy decided"
                );
                return Err(StanzaErrorCondition::ServiceUnavailable.into());
            }
            if xml::chat_state_only(&view)? {
                tracing::info!(
                    operation = "store",
                    outcome = "discarded",
                    reason = "chat_state_only",
                    recipient_jid = ?message.recipient.as_str(),
                    "offline message policy decided"
                );
                return Ok(StoreOutcome::Discarded);
            }
            let limits = self
                .limits
                .get(message.recipient.domain())
                .copied()
                .unwrap_or_default();
            let message_count = match transaction.offline_count(message.recipient).await {
                Ok(count) => count,
                Err(error) => return store_error(error, message.recipient, "offline_count"),
            };
            if message_count >= limits.max_messages_per_account.get() as usize {
                tracing::info!(
                    operation = "store",
                    outcome = "rejected",
                    reason = "quota_exceeded",
                    message_count,
                    limit = limits.max_messages_per_account.get(),
                    recipient_jid = ?message.recipient.as_str(),
                    "offline message policy decided"
                );
                return Err(HandlerError::described(
                    StanzaErrorCondition::ResourceConstraint,
                    lonewolf_xmpp::stanza::StanzaErrorText::Limit {
                        prefix: "The offline message queue has reached its limit of ",
                        max: limits.max_messages_per_account.get() as usize,
                        suffix: " messages. Retry after the recipient retrieves queued messages.",
                    },
                ));
            }
            let (stored_at, stanza) = match message.prepared {
                Some(prepared) => (prepared.stored_at, Cow::Borrowed(prepared.xml.as_str())),
                None => {
                    let (stored_at, xml) = xml::stamped(&message, scratch)?;
                    (stored_at, Cow::Owned(xml))
                }
            };
            let sequence = match transaction
                .push_offline_message(message.recipient, stored_at, stanza.as_bytes())
                .await
            {
                Ok(sequence) => sequence,
                Err(error) => return store_error(error, message.recipient, "offline_push"),
            };
            Ok(StoreOutcome::Stored(sequence))
        })
    }

    fn backlog<'a>(
        &'a self,
        account: &'a AccountKey,
        transaction: &'a S::Read,
    ) -> PresenceFuture<'a, Option<Backlog>> {
        Box::pin(async move {
            let through = transaction
                .last_offline_sequence(account)
                .await
                .map_err(|error| offline_error(error, "offline_backlog"))?;
            let Some(through) = through else {
                tracing::info!(
                    operation = "backlog",
                    outcome = "empty",
                    owner_jid = ?account.as_str(),
                    "offline backlog snapshot read"
                );
                return Ok(None);
            };
            let page = transaction
                .offline_page(
                    account,
                    None,
                    through,
                    REPLAY_PAGE_BYTES,
                    OfflinePage::new(),
                )
                .await
                .map_err(|error| offline_error(error, "offline_backlog"))?;
            tracing::info!(
                operation = "backlog",
                outcome = "available",
                page_count = page.len(),
                complete = page.is_complete(),
                owner_jid = ?account.as_str(),
                "offline backlog snapshot read"
            );
            Ok(Some(Backlog { through, page }))
        })
    }

    fn backlog_page<'a>(
        &'a self,
        account: &'a AccountKey,
        transaction: &'a S::Read,
        after: OfflineSequence,
        through: OfflineSequence,
        page: OfflinePage,
    ) -> PresenceFuture<'a, OfflinePage> {
        Box::pin(async move {
            transaction
                .offline_page(account, Some(after), through, REPLAY_PAGE_BYTES, page)
                .await
                .map_err(|error| offline_error(error, "offline_backlog"))
        })
    }

    fn replay_contains<'a>(
        &'a self,
        account: &'a AccountKey,
        sequence: OfflineSequence,
        transaction: &'a S::Read,
    ) -> PresenceFuture<'a, bool> {
        Box::pin(async move {
            transaction
                .contains_offline_message(account, sequence)
                .await
                .map_err(|error| offline_error(error, "offline_replay_contains"))
        })
    }

    fn acknowledge<'a>(
        &'a self,
        account: &'a AccountKey,
        through: OfflineSequence,
        transaction: &'a mut S::Write,
    ) -> ExtensionFuture<'a, Result<(), HandlerError>> {
        Box::pin(async move {
            transaction
                .remove_offline_messages_through(account, through)
                .await
                .map_err(|error| offline_error(error, "offline_acknowledge"))?;
            Ok(())
        })
    }

    fn acknowledge_one<'a>(
        &'a self,
        account: &'a AccountKey,
        sequence: OfflineSequence,
        transaction: &'a mut S::Write,
    ) -> ExtensionFuture<'a, Result<(), HandlerError>> {
        Box::pin(async move {
            transaction
                .remove_offline_message(account, sequence)
                .await
                .map_err(|error| offline_error(error, "offline_acknowledge"))?;
            Ok(())
        })
    }
}

fn store_error(
    error: OfflineError,
    recipient: &AccountKey,
    operation: &'static str,
) -> Result<StoreOutcome, HandlerError> {
    let reason = match &error {
        OfflineError::NoAccount => {
            tracing::debug!(
                operation = "store",
                outcome = "discarded",
                reason = "no_account",
                recipient_jid = ?recipient.as_str(),
                "offline message policy decided"
            );
            return Ok(StoreOutcome::NoRecipient);
        }
        OfflineError::ValueTooLarge => "value_too_large",
        OfflineError::Storage(_) => return Err(offline_error(error, operation)),
    };
    tracing::info!(
        operation = "store",
        outcome = "rejected",
        reason,
        recipient_jid = ?recipient.as_str(),
        "offline message policy decided"
    );
    Err(offline_error(error, operation))
}

fn offline_error(error: OfflineError, operation: &'static str) -> HandlerError {
    match error {
        OfflineError::NoAccount => StanzaErrorCondition::ServiceUnavailable.into(),
        OfflineError::ValueTooLarge => HandlerError::described(
            StanzaErrorCondition::ResourceConstraint,
            lonewolf_xmpp::stanza::StanzaErrorText::Static(
                "The message exceeds the offline storage size limit. Send a smaller message.",
            ),
        ),
        OfflineError::Storage(error) => HandlerError::Internal {
            condition: StanzaErrorCondition::InternalServerError,
            failure: Failure {
                kind: FailureKind::Storage(error.kind()),
                operation,
            },
        },
    }
}

#[cfg(test)]
mod tests;
