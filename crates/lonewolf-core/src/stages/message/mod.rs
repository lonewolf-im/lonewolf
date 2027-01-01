// SPDX-License-Identifier: Apache-2.0

use futures_channel::oneshot;
use lonewolf_extension::delivery::{HandlerError, SessionId};
use lonewolf_extension::message::{StoreOutcome, UndeliverableMessage};
use lonewolf_extension::policy::{Direction, Verdict};
use lonewolf_storage::account::AccountKey;
use lonewolf_storage::{RedbRead, Storage};
use lonewolf_util::arena::{Arena, ArenaConfig, ChunkAllocator};
use lonewolf_xmpp::jid::Jid;
use lonewolf_xmpp::stanza::{MessageType, StanzaErrorCondition, StanzaType};

use super::{Stage, StageFailure};
use crate::delivery::{
    CopiedSessions, EffectsError, Pending, StoreAdmission, StoredDelivery, commit_and_store,
    report_failure, report_handler_failure, storage_failure,
};
use crate::order::Ticket;
use crate::router::local::SessionLiveness;
use crate::router::metrics::MessageOutcome;
use crate::router::{Admitted, Destination, RoutedStanza, RouterError, RouterHandle};
use crate::stages::ingress::checks::{self, Snapshot};
use crate::stages::policy::{self, Check, Selection};

#[derive(Clone, Copy)]
pub(crate) enum MissingRecipientPolicy {
    Discard,
    Reject,
}

pub(crate) enum DeliveryOutcome<A: ChunkAllocator> {
    Routed {
        admitted: Admitted,
        copies: Option<Vec<SessionId>>,
    },
    Stored {
        admitted: Admitted,
        copies: Option<Vec<SessionId>>,
    },
    /// RFC 6121 or the offline fallback discards the message without a reply.
    Discarded,
    Retired,
    Policy {
        stanza: RoutedStanza<A>,
        verdict: Verdict,
    },
    Rejected {
        stanza: RoutedStanza<A>,
        condition: StanzaErrorCondition,
        text: lonewolf_xmpp::stanza::StanzaErrorText,
    },
}

impl<A: ChunkAllocator> DeliveryOutcome<A> {
    /// Replaces the message of a refusal, which every reply to the sender repeats.
    pub(crate) fn refuse_as(&mut self, message: RoutedStanza<A>) {
        if let Self::Policy { stanza, .. } | Self::Rejected { stanza, .. } = self {
            *stanza = message;
        }
    }
}

/// Separates a policy verdict from a routing failure for callers that act on the difference.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Refusal {
    Policy,
    PolicyFailure,
    Router(RouterError),
    Declined,
}

/// The place in the order that an archived message keeps until its copies are queued.
pub(crate) enum Turn {
    Released,
    Held(Ticket),
    /// The message is stored offline, and its second place waits for the first one.
    Stored {
        first: Ticket,
        copied: CopiedSessions,
        rerouting: Rerouting,
    },
}

pub(crate) type Rerouting = Pending<Result<StoreAdmission, EffectsError>>;

pub(crate) struct Resolved<A: ChunkAllocator> {
    pub(crate) outcome: DeliveryOutcome<A>,
    pub(crate) refusal: Option<Refusal>,
    pub(crate) turn: Turn,
}

impl<A: ChunkAllocator> Resolved<A> {
    fn plain(outcome: DeliveryOutcome<A>) -> Self {
        Self {
            outcome,
            refusal: None,
            turn: Turn::Released,
        }
    }

    fn refused(outcome: DeliveryOutcome<A>, refusal: Refusal) -> Self {
        Self {
            outcome,
            refusal: Some(refusal),
            turn: Turn::Released,
        }
    }
}

enum StorePreparation<A: ChunkAllocator> {
    Rejected {
        stanza: RoutedStanza<A>,
        error: HandlerError,
        refusal: Refusal,
    },
    Discarded,
    Retired,
    Policy {
        stanza: RoutedStanza<A>,
        verdict: Verdict,
        failed: bool,
    },
    Committed(Rerouting),
}

pub(crate) enum MessageRecipients {
    Allowed(Option<Vec<SessionId>>),
    Refused(Verdict),
}

pub(crate) async fn concrete_recipients<A: ChunkAllocator + Clone>(
    router: &RouterHandle<A>,
    allocator: &A,
    snapshot: Option<&RedbRead>,
    source: Option<&AccountKey>,
    recipient: Option<&AccountKey>,
    stanza: &RoutedStanza<A>,
) -> Result<MessageRecipients, StageFailure> {
    let (Some(snapshot), Some(source), Some(recipient)) = (snapshot, source, recipient) else {
        return Ok(MessageRecipients::Allowed(None));
    };
    if source == recipient || !Selection::Explicit.configured(router, source.domain()) {
        return Ok(MessageRecipients::Allowed(None));
    }
    let view = stanza.resolve()?;
    let kind = view.stanza_type();
    let StanzaType::Message(message_kind) = kind else {
        return Err(StageFailure);
    };
    let to = view.to()?.ok_or(StageFailure)?;
    if to.is_bare() && matches!(message_kind, MessageType::Error | MessageType::Groupchat) {
        return Ok(MessageRecipients::Allowed(None));
    }
    let targets = router
        .message_targets(recipient, to.resourcepart(), message_kind)
        .await
        .map_err(|_| StageFailure)?;
    if targets.is_empty() {
        return Ok(MessageRecipients::Allowed(Some(Vec::new())));
    }
    let has_direct = targets.iter().any(|target| target.direct);
    let mut allowed = Vec::with_capacity(targets.len());
    let mut has_allowed_original = false;
    let mut refusal = Verdict::Allow;
    let mut arena = Arena::try_new_in(ArenaConfig::default(), allocator.clone())?;
    for target in targets {
        let verdict = if target.direct {
            Verdict::Allow
        } else {
            let jid = Jid::from_trusted_parts_in(
                to.localpart(),
                to.domainpart(),
                Some(&target.resource),
                &mut arena,
            )?;
            let checks = [Check {
                account: source,
                direction: Direction::Outbound,
                peer: jid.resolve(&arena)?,
            }];
            policy::evaluate_selected_in(router, snapshot, kind, &checks, Selection::Explicit)
                .await?
        };
        if verdict == Verdict::Allow {
            allowed.push(target.session);
            has_allowed_original |= target.direct || (!has_direct && target.bare);
        } else if !has_direct && target.bare {
            refusal = refusal.strictest(verdict);
        }
    }
    if !has_allowed_original && refusal != Verdict::Allow {
        return Ok(MessageRecipients::Refused(refusal));
    }
    Ok(MessageRecipients::Allowed(Some(allowed)))
}

pub(crate) struct DeliveryAdmission<'a> {
    pub(crate) source: Option<&'a AccountKey>,
    pub(crate) liveness: Option<&'a SessionLiveness>,
    pub(crate) ticket: Option<Ticket>,
    /// Returns the ticket in [`Resolved::turn`] instead of releasing it after the delivery.
    pub(crate) keeps_turn: bool,
    pub(crate) recipients: Option<Vec<SessionId>>,
}

#[cfg(test)]
pub(crate) async fn deliver_addressed<A: ChunkAllocator + Clone + 'static>(
    stage: &Stage<'_, A>,
    routed: RoutedStanza<A>,
    kind: MessageType,
    missing_recipient: MissingRecipientPolicy,
    admission: DeliveryAdmission<'_>,
) -> Result<DeliveryOutcome<A>, StageFailure> {
    deliver_resolved(stage, routed, kind, missing_recipient, admission)
        .await
        .map(|resolved| resolved.outcome)
}

/// Requires a stanza with an authenticated sender.
pub(crate) async fn deliver_resolved<A: ChunkAllocator + Clone + 'static>(
    stage: &Stage<'_, A>,
    routed: RoutedStanza<A>,
    kind: MessageType,
    missing_recipient: MissingRecipientPolicy,
    mut admission: DeliveryAdmission<'_>,
) -> Result<Resolved<A>, StageFailure> {
    let mut result =
        deliver_unrecorded(stage, routed, kind, missing_recipient, &mut admission).await;
    if admission.keeps_turn
        && let Some(ticket) = admission.ticket
        && let Ok(resolved) = &mut result
    {
        resolved.turn = Turn::Held(ticket);
    }
    let outcome = match &result {
        Ok(Resolved {
            outcome: DeliveryOutcome::Routed { .. },
            ..
        }) => MessageOutcome::Routed,
        Ok(Resolved {
            outcome: DeliveryOutcome::Stored { .. },
            ..
        }) => MessageOutcome::Stored,
        Ok(Resolved {
            outcome: DeliveryOutcome::Discarded,
            ..
        }) => MessageOutcome::Discarded,
        Ok(Resolved {
            outcome: DeliveryOutcome::Retired | DeliveryOutcome::Policy { .. },
            ..
        }) => return result,
        Ok(Resolved {
            outcome: DeliveryOutcome::Rejected { .. },
            ..
        }) => MessageOutcome::Rejected,
        Err(_) => MessageOutcome::Failed,
    };
    stage.router.metrics().message(outcome);
    result
}

#[cfg(test)]
pub(crate) async fn deliver<A: ChunkAllocator + Clone + 'static>(
    stage: &Stage<'_, A>,
    stanza: RoutedStanza<A>,
    kind: MessageType,
    missing_recipient: MissingRecipientPolicy,
) -> Result<DeliveryOutcome<A>, StageFailure> {
    deliver_addressed(
        stage,
        stanza,
        kind,
        missing_recipient,
        DeliveryAdmission {
            source: None,
            liveness: None,
            ticket: None,
            keeps_turn: false,
            recipients: None,
        },
    )
    .await
}

async fn deliver_unrecorded<A: ChunkAllocator + Clone + 'static>(
    stage: &Stage<'_, A>,
    routed: RoutedStanza<A>,
    kind: MessageType,
    missing_recipient: MissingRecipientPolicy,
    admission: &mut DeliveryAdmission<'_>,
) -> Result<Resolved<A>, StageFailure> {
    let DeliveryAdmission {
        source, liveness, ..
    } = *admission;
    let recipients = admission.recipients.take();
    if liveness.is_some_and(|session| !session.is_alive()) {
        return Ok(Resolved::plain(DeliveryOutcome::Retired));
    }
    let (bare, destination) = {
        let view = routed.resolve()?;
        let to = view.to()?.ok_or(StageFailure)?;
        (to.resourcepart().is_none(), stage.router.destination(to))
    };
    if bare
        && kind == MessageType::Error
        && !(destination == Destination::Remote && stage.router.federation_enabled())
    {
        return Ok(Resolved::plain(DeliveryOutcome::Discarded));
    }
    if bare && kind == MessageType::Groupchat && destination != Destination::Remote {
        return Ok(Resolved::refused(
            DeliveryOutcome::Rejected {
                stanza: routed,
                condition: StanzaErrorCondition::ServiceUnavailable,
                text: StanzaErrorCondition::ServiceUnavailable.default_text(),
            },
            Refusal::Declined,
        ));
    }
    let route = stage
        .router
        .route_addressed_message(routed.clone(), liveness.cloned(), recipients.as_deref())
        .await;
    let admitted = match route {
        Ok(Some(admitted)) => admitted,
        Ok(None) => return Ok(Resolved::plain(DeliveryOutcome::Retired)),
        Err(error) => {
            if kind == MessageType::Error
                || (bare && kind == MessageType::Headline && error == RouterError::NotFound)
                || (kind == MessageType::Headline && error == RouterError::Offline)
            {
                return Ok(Resolved::refused(
                    DeliveryOutcome::Discarded,
                    Refusal::Router(error),
                ));
            }
            if error == RouterError::Offline
                && matches!(kind, MessageType::Normal | MessageType::Chat)
            {
                if !admission.keeps_turn {
                    drop(admission.ticket.take());
                }
                let first = &mut admission.ticket;
                return store_resolved(
                    stage,
                    routed,
                    missing_recipient,
                    source,
                    liveness,
                    first,
                    recipients,
                )
                .await;
            }
            let condition = match error {
                RouterError::Busy
                | RouterError::ResourceLimit
                | RouterError::NamespaceLimit
                | RouterError::DirectedPresenceLimit => StanzaErrorCondition::ResourceConstraint,
                RouterError::InvalidTarget | RouterError::InvalidResource => {
                    StanzaErrorCondition::BadRequest
                }
                RouterError::RemoteUnsupported if destination == Destination::Remote => {
                    StanzaErrorCondition::RemoteServerNotFound
                }
                RouterError::RemoteNotFound => StanzaErrorCondition::RemoteServerNotFound,
                RouterError::RemoteTimeout => StanzaErrorCondition::RemoteServerTimeout,
                RouterError::NotFound | RouterError::Offline | RouterError::RemoteUnsupported => {
                    StanzaErrorCondition::ServiceUnavailable
                }
                RouterError::Unavailable | RouterError::Stopped => {
                    return Err(StageFailure);
                }
            };
            return Ok(Resolved::refused(
                DeliveryOutcome::Rejected {
                    stanza: routed,
                    condition,
                    text: condition.default_text(),
                },
                Refusal::Router(error),
            ));
        }
    };
    Ok(Resolved::plain(DeliveryOutcome::Routed {
        admitted,
        copies: recipients,
    }))
}

#[cfg(test)]
async fn store<A: ChunkAllocator + Clone + 'static>(
    stage: &Stage<'_, A>,
    routed: RoutedStanza<A>,
    missing_recipient: MissingRecipientPolicy,
    source: Option<&AccountKey>,
    liveness: Option<&SessionLiveness>,
) -> Result<DeliveryOutcome<A>, StageFailure> {
    store_resolved(
        stage,
        routed,
        missing_recipient,
        source,
        liveness,
        &mut None,
        None,
    )
    .await
    .map(|resolved| resolved.outcome)
}

async fn store_resolved<A: ChunkAllocator + Clone + 'static>(
    stage: &Stage<'_, A>,
    routed: RoutedStanza<A>,
    missing_recipient: MissingRecipientPolicy,
    source: Option<&AccountKey>,
    liveness: Option<&SessionLiveness>,
    first: &mut Option<Ticket>,
    recipients: Option<Vec<SessionId>>,
) -> Result<Resolved<A>, StageFailure> {
    let (report_ordered, ordered) = first
        .is_some()
        .then(|| {
            let (report, ordered) = oneshot::channel();
            let copied = CopiedSessions::default();
            ((report, copied.clone()), (ordered, copied))
        })
        .unzip();
    let recipient = AccountKey::try_from(routed.resolve()?.to()?.ok_or(StageFailure)?.bare())
        .map_err(|_| StageFailure)?;
    let Some(handler) = stage.router.message_handler(recipient.domain()).cloned() else {
        tracing::info!(
            operation = "store",
            outcome = "rejected",
            reason = "missing_handler",
            recipient_jid = ?recipient.as_str(),
            "offline message policy decided"
        );
        return Ok(Resolved::refused(
            DeliveryOutcome::Rejected {
                stanza: routed,
                condition: StanzaErrorCondition::ServiceUnavailable,
                text: StanzaErrorCondition::ServiceUnavailable.default_text(),
            },
            Refusal::Router(RouterError::Offline),
        ));
    };
    let prepare = async {
        let received_at = crate::clock::wall_now();
        let prepared = {
            let mut scratch = Arena::try_new_in(ArenaConfig::default(), stage.allocator.clone())?;
            // The prepared record copies the stanza, so it holds whatever secret made the stanza ask for a wipe.
            if routed.wipes_on_release() {
                scratch.wipe_on_release();
            }
            handler.prepare(
                &UndeliverableMessage {
                    recipient: &recipient,
                    stanza: &routed,
                    received_at,
                    prepared: None,
                },
                &mut scratch,
            )
        };
        let prepared = match prepared {
            Ok(prepared) => prepared,
            Err(error) => {
                report_handler_failure(&error, &recipient);
                return Ok(StorePreparation::Rejected {
                    stanza: routed,
                    error,
                    refusal: Refusal::Declined,
                });
            }
        };
        let mut transaction = stage.storage.begin_write().await.map_err(|error| {
            report_failure(
                storage_failure(error, "offline_store_begin_write"),
                &recipient,
            );
            StageFailure
        })?;
        if liveness.is_some_and(|session| !session.is_alive()) {
            return Ok(StorePreparation::Retired);
        }
        let snapshot = if checks::explicit_applies(stage.router, source, Some(&recipient)) {
            let snapshot = stage.storage.begin_read().await.map_err(|error| {
                report_failure(
                    storage_failure(error, "offline_store_policy_begin_read"),
                    &recipient,
                );
                StageFailure
            })?;
            let evaluated = checks::check_selected_flagged(
                (stage.router, stage.storage),
                source,
                Some(&recipient),
                &routed.resolve()?,
                None,
                Snapshot::Ordered(&snapshot),
                Selection::Explicit,
            )
            .await?;
            if evaluated.verdict != Verdict::Allow {
                return Ok(StorePreparation::Policy {
                    stanza: routed,
                    verdict: evaluated.verdict,
                    failed: evaluated.failed,
                });
            }
            source
                .filter(|source| Selection::Explicit.configured(stage.router, source.domain()))
                .map(|_| snapshot)
        } else {
            None
        };
        if liveness.is_some_and(|session| !session.is_alive()) {
            return Ok(StorePreparation::Retired);
        }
        let mut scratch = Arena::try_new_in(ArenaConfig::default(), stage.allocator.clone())?;
        if routed.wipes_on_release() {
            scratch.wipe_on_release();
        }
        let outcome = handler
            .store(
                UndeliverableMessage {
                    recipient: &recipient,
                    stanza: &routed,
                    received_at,
                    prepared: prepared.as_ref(),
                },
                &mut transaction,
                &mut scratch,
            )
            .await;
        drop(scratch);
        if liveness.is_some_and(|session| !session.is_alive()) {
            return Ok(StorePreparation::Retired);
        }
        Ok::<_, StageFailure>(match outcome {
            Err(error) => {
                drop(transaction);
                report_handler_failure(&error, &recipient);
                StorePreparation::Rejected {
                    stanza: routed,
                    error,
                    refusal: Refusal::Declined,
                }
            }
            Ok(StoreOutcome::Discarded) => {
                drop(transaction);
                StorePreparation::Discarded
            }
            Ok(StoreOutcome::NoRecipient) => {
                drop(transaction);
                match missing_recipient {
                    MissingRecipientPolicy::Discard => StorePreparation::Discarded,
                    MissingRecipientPolicy::Reject => StorePreparation::Rejected {
                        stanza: routed,
                        error: StanzaErrorCondition::ServiceUnavailable.into(),
                        refusal: Refusal::Router(RouterError::Offline),
                    },
                }
            }
            Ok(StoreOutcome::Stored(sequence)) => StorePreparation::Committed(commit_and_store(
                stage.work.start(),
                stage.router.clone(),
                transaction,
                handler,
                StoredDelivery {
                    source: source.cloned(),
                    recipient,
                    sequence,
                    stanza: routed,
                    policy: snapshot.map(|snapshot| (stage.allocator.clone(), snapshot)),
                    ordered: report_ordered,
                },
            )),
        })
    };
    match prepare.await? {
        StorePreparation::Rejected {
            stanza,
            error,
            refusal,
        } => Ok(Resolved::refused(
            DeliveryOutcome::Rejected {
                stanza,
                condition: error.condition(),
                text: error.text(),
            },
            refusal,
        )),
        StorePreparation::Discarded => Ok(Resolved::plain(DeliveryOutcome::Discarded)),
        StorePreparation::Retired => Ok(Resolved::plain(DeliveryOutcome::Retired)),
        StorePreparation::Policy {
            stanza,
            verdict,
            failed,
        } => Ok(Resolved::refused(
            DeliveryOutcome::Policy { stanza, verdict },
            if failed {
                Refusal::PolicyFailure
            } else {
                Refusal::Policy
            },
        )),
        StorePreparation::Committed(rerouting) => {
            if let Some((ordered, copied)) = ordered
                && ordered.await.is_ok()
                && let Some(first) = first.take()
            {
                return Ok(Resolved {
                    turn: Turn::Stored {
                        first,
                        copied,
                        rerouting,
                    },
                    ..Resolved::plain(DeliveryOutcome::Stored {
                        admitted: Admitted::None,
                        copies: recipients,
                    })
                });
            }
            let admission = finish_rerouting(rerouting).await?;
            Ok(Resolved::plain(DeliveryOutcome::Stored {
                admitted: admission.admitted,
                copies: admission.copies,
            }))
        }
    }
}

pub(crate) async fn finish_rerouting(rerouting: Rerouting) -> Result<StoreAdmission, StageFailure> {
    rerouting
        .finished()
        .await
        .ok_or(StageFailure)?
        .map_err(|_| StageFailure)
}

#[cfg(test)]
mod tests;
