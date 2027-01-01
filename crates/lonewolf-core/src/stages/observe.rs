// SPDX-License-Identifier: Apache-2.0

use lonewolf_extension::observer::{
    ContactPresence, ContactPresenceKind, MessageEvent, MessageOutcome, SessionChange,
};
use lonewolf_storage::account::AccountKey;
use lonewolf_util::arena::ChunkAllocator;
use lonewolf_xmpp::stanza::{PresenceType, RoutedStanza};

use super::Stage;
use super::message::DeliveryOutcome;
use super::service::ServiceOutcome;
use crate::delivery::RouterDelivery;
use crate::router::RouterHandle;

pub(crate) async fn message<A: ChunkAllocator + Clone>(
    stage: &Stage<'_, A>,
    delivery: &RouterDelivery<A>,
    event: MessageEvent<'_, A>,
) {
    for (name, observer) in stage.router.message_observers(event.account.domain()) {
        if observer
            .observe(event, stage.storage, delivery)
            .await
            .is_err()
        {
            tracing::error!(
                failure_kind = "delivery",
                operation = "message_observer",
                extension = name,
                account_jid = ?event.account.as_str(),
                "internal operation failed"
            );
        }
    }
}

pub(crate) async fn session<A: ChunkAllocator + Clone>(
    stage: &Stage<'_, A>,
    delivery: &RouterDelivery<A>,
    change: SessionChange<'_, A>,
) {
    for (name, observer) in stage.router.session_observers(change.session.domainpart()) {
        if observer
            .session_changed(change, stage.storage, delivery)
            .await
            .is_err()
        {
            tracing::error!(
                failure_kind = "delivery",
                operation = "session_observer",
                extension = name,
                account_jid = ?change.session.bare().as_str(),
                "internal operation failed"
            );
        }
    }
}

/// Returns none when no observer of the account's host wants this presence.
pub(crate) fn observed_presence_kind<A: ChunkAllocator + Clone>(
    router: &RouterHandle<A>,
    account: &AccountKey,
    kind: PresenceType,
) -> Option<ContactPresenceKind> {
    let kind = match kind {
        PresenceType::Available => ContactPresenceKind::Available,
        PresenceType::Unavailable => ContactPresenceKind::Unavailable,
        PresenceType::Error => ContactPresenceKind::Error,
        PresenceType::Subscribe
        | PresenceType::Subscribed
        | PresenceType::Unsubscribe
        | PresenceType::Unsubscribed
        | PresenceType::Probe => return None,
    };
    (!router
        .contact_presence_observers(account.domain())
        .is_empty())
    .then_some(kind)
}

pub(crate) async fn contact_presence<A: ChunkAllocator + Clone + 'static>(
    stage: &Stage<'_, A>,
    account: &AccountKey,
    kind: ContactPresenceKind,
    stanza: &RoutedStanza<A>,
) {
    let delivery = RouterDelivery::new(stage.router, stage.storage, stage.allocator, None);
    let presence = ContactPresence {
        account,
        kind,
        stanza,
    };
    for (name, observer) in stage.router.contact_presence_observers(account.domain()) {
        if observer
            .contact_presence(presence, stage.storage, &delivery)
            .await
            .is_err()
        {
            tracing::error!(
                failure_kind = "delivery",
                operation = "contact_presence_observer",
                extension = name,
                account_jid = ?account.as_str(),
                "internal operation failed"
            );
        }
    }
}

impl<A: ChunkAllocator> From<&DeliveryOutcome<A>> for MessageOutcome {
    fn from(outcome: &DeliveryOutcome<A>) -> Self {
        match outcome {
            DeliveryOutcome::Routed { .. } => Self::Routed,
            DeliveryOutcome::Stored { .. } => Self::Stored,
            DeliveryOutcome::Discarded | DeliveryOutcome::Retired => Self::Discarded,
            DeliveryOutcome::Rejected { .. } | DeliveryOutcome::Policy { .. } => Self::Rejected,
        }
    }
}

impl<A: ChunkAllocator> From<&ServiceOutcome<A>> for MessageOutcome {
    fn from(outcome: &ServiceOutcome<A>) -> Self {
        match outcome {
            ServiceOutcome::Handled => Self::Forwarded,
            ServiceOutcome::Rejected { .. } => Self::Rejected,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::error::Error;
    use std::sync::Arc;

    use compio::runtime::Runtime;
    use lonewolf_extension::archive::ArchiveId;
    use lonewolf_extension::delivery::{DeliveryError, DeliveryFuture, DeliveryHandle};
    use lonewolf_extension::observer::{
        ContactPresenceObserver, MessageObserver, MessageRole, SessionEvent, SessionObserver,
    };
    use lonewolf_extension::{Extension, Extensions, RegistrationError, Slots};
    use lonewolf_storage::RedbStorage;
    use lonewolf_storage::account::AccountKey;
    use lonewolf_util::arena::{Arena, GlobalChunkAllocator};
    use lonewolf_xmpp::jid::Jid;
    use lonewolf_xmpp::stanza::{MessageType, RoutedStanza, Stanza, StanzaNamespace, StanzaType};
    use parking_lot::Mutex as PlMutex;

    use super::*;
    use crate::config::Config;
    use crate::delivery::WorkGroup;
    use crate::hosts::Hosts;
    use crate::router::Router;
    use crate::router::local::LocalRouter;

    type TestResult<T = ()> = Result<T, Box<dyn Error>>;
    type Call = (
        &'static str,
        String,
        MessageRole,
        MessageOutcome,
        Option<ArchiveId>,
    );

    struct RecordingObserver {
        name: &'static str,
        fail: bool,
        calls: Arc<PlMutex<Vec<Call>>>,
    }

    impl Extension<GlobalChunkAllocator, RedbStorage> for RecordingObserver {
        fn name(&self) -> &'static str {
            self.name
        }

        fn register(
            self: Arc<Self>,
            _: &str,
            slots: &mut Slots<'_, GlobalChunkAllocator, RedbStorage>,
        ) -> Result<(), RegistrationError> {
            slots.message_observer(self);
            Ok(())
        }
    }

    impl MessageObserver<GlobalChunkAllocator, RedbStorage> for RecordingObserver {
        fn observe<'a>(
            &'a self,
            event: MessageEvent<'a, GlobalChunkAllocator>,
            _: &'a RedbStorage,
            _: &'a dyn DeliveryHandle<GlobalChunkAllocator>,
        ) -> DeliveryFuture<'a> {
            Box::pin(async move {
                self.calls.lock().push((
                    self.name,
                    event.account.as_str().into(),
                    event.role,
                    event.outcome,
                    event.archived,
                ));
                if self.fail {
                    Err(DeliveryError)
                } else {
                    Ok(())
                }
            })
        }
    }

    fn account(value: &str) -> TestResult<AccountKey> {
        let mut arena = Arena::try_new(Default::default())?;
        let jid = Jid::parse_in(value, &mut arena)?;
        Ok(AccountKey::try_from(jid.resolve(&arena)?)?)
    }

    #[test]
    fn observers_keep_host_enable_order_and_continue_after_failure() -> TestResult {
        Runtime::new()?.block_on(async {
            let directory = tempfile::tempdir()?;
            let storage = RedbStorage::open(directory.path().join("lonewolf.dat"))?;
            let config = Config::default();
            let hosts = Hosts::new(&config.hosts, None)?;
            let calls = Arc::new(PlMutex::new(Vec::new()));
            let mut extensions = Extensions::default();
            for (name, fail) in [("z-first", true), ("a-second", false)] {
                extensions.register(Arc::new(RecordingObserver {
                    name,
                    fail,
                    calls: Arc::clone(&calls),
                }))?;
            }
            let router = Router::new(hosts, LocalRouter::new(GlobalChunkAllocator))
                .with_extensions(BTreeMap::from([
                    (
                        "localhost".into(),
                        extensions.enable_host("localhost", ["z-first", "a-second"])?,
                    ),
                    (
                        "other.localhost".into(),
                        extensions.enable_host("other.localhost", ["a-second"])?,
                    ),
                ]));
            let handle = router.handle();
            assert!(handle.message_observers("unknown.localhost").is_empty());
            let work = WorkGroup::new().handle();
            let stage = Stage {
                router: &handle,
                storage: &storage,
                allocator: &GlobalChunkAllocator,
                work: &work,
            };
            let delivery = RouterDelivery::new(&handle, &storage, &GlobalChunkAllocator, None);
            let sender = account("alice@localhost")?;
            let recipient = account("bob@other.localhost")?;
            let mut arena = Arena::try_new(Default::default())?;
            let stanza = Stanza::builder_in(
                StanzaType::Message(MessageType::Chat),
                StanzaNamespace::Client,
                &mut arena,
            )
            .id(Some("private-client-stanza-id"))?
            .build()?;
            let stanza = RoutedStanza::from_parts(stanza, arena);
            let event = MessageEvent {
                account: &sender,
                role: MessageRole::Sent,
                stanza: &stanza,
                outcome: MessageOutcome::Routed,
                archived: Some(ArchiveId::new(7, 0)),
                holders: &[],
                rejection: None,
            };
            message(&stage, &delivery, event).await;
            message(
                &stage,
                &delivery,
                MessageEvent {
                    account: &recipient,
                    role: MessageRole::Received,
                    archived: Some(ArchiveId::new(8, 0)),
                    ..event
                },
            )
            .await;
            assert_eq!(
                *calls.lock(),
                [
                    (
                        "z-first",
                        "alice@localhost".into(),
                        MessageRole::Sent,
                        MessageOutcome::Routed,
                        Some(ArchiveId::new(7, 0))
                    ),
                    (
                        "a-second",
                        "alice@localhost".into(),
                        MessageRole::Sent,
                        MessageOutcome::Routed,
                        Some(ArchiveId::new(7, 0))
                    ),
                    (
                        "a-second",
                        "bob@other.localhost".into(),
                        MessageRole::Received,
                        MessageOutcome::Routed,
                        Some(ArchiveId::new(8, 0))
                    ),
                ]
            );
            router.shutdown().await?;
            Ok(())
        })
    }

    struct RecordingSessionObserver {
        name: &'static str,
        fail: bool,
        calls: Arc<PlMutex<Vec<(&'static str, String)>>>,
    }

    impl Extension<GlobalChunkAllocator, RedbStorage> for RecordingSessionObserver {
        fn name(&self) -> &'static str {
            self.name
        }

        fn register(
            self: Arc<Self>,
            _: &str,
            slots: &mut Slots<'_, GlobalChunkAllocator, RedbStorage>,
        ) -> Result<(), RegistrationError> {
            slots.session_observer(self);
            Ok(())
        }
    }

    impl SessionObserver<GlobalChunkAllocator, RedbStorage> for RecordingSessionObserver {
        fn session_changed<'a>(
            &'a self,
            change: SessionChange<'a, GlobalChunkAllocator>,
            _: &'a RedbStorage,
            _: &'a dyn DeliveryHandle<GlobalChunkAllocator>,
        ) -> DeliveryFuture<'a> {
            Box::pin(async move {
                self.calls
                    .lock()
                    .push((self.name, change.session.as_str().into()));
                if self.fail {
                    Err(DeliveryError)
                } else {
                    Ok(())
                }
            })
        }
    }

    #[test]
    fn session_observers_keep_host_enable_order_and_continue_after_failure() -> TestResult {
        Runtime::new()?.block_on(async {
            let directory = tempfile::tempdir()?;
            let storage = RedbStorage::open(directory.path().join("lonewolf.dat"))?;
            let config = Config::default();
            let hosts = Hosts::new(&config.hosts, None)?;
            let calls = Arc::new(PlMutex::new(Vec::new()));
            let mut extensions = Extensions::default();
            for (name, fail) in [("z-first", true), ("a-second", false)] {
                extensions.register(Arc::new(RecordingSessionObserver {
                    name,
                    fail,
                    calls: Arc::clone(&calls),
                }))?;
            }
            let router = Router::new(hosts, LocalRouter::new(GlobalChunkAllocator))
                .with_extensions(BTreeMap::from([
                    (
                        "localhost".into(),
                        extensions.enable_host("localhost", ["z-first", "a-second"])?,
                    ),
                    (
                        "other.localhost".into(),
                        extensions.enable_host("other.localhost", ["a-second"])?,
                    ),
                ]));
            let handle = router.handle();
            assert!(handle.session_observers("unknown.localhost").is_empty());
            let work = WorkGroup::new().handle();
            let stage = Stage {
                router: &handle,
                storage: &storage,
                allocator: &GlobalChunkAllocator,
                work: &work,
            };
            let delivery = RouterDelivery::new(&handle, &storage, &GlobalChunkAllocator, None);
            let mut arena = Arena::try_new(Default::default())?;
            let first = Jid::parse_in("alice@localhost/a", &mut arena)?;
            let second = Jid::parse_in("bob@other.localhost/b", &mut arena)?;
            let unknown = Jid::parse_in("carol@unknown.localhost/c", &mut arena)?;
            for session_jid in [first, second, unknown] {
                session(
                    &stage,
                    &delivery,
                    SessionChange {
                        session: session_jid.resolve(&arena)?,
                        event: SessionEvent::Bound,
                    },
                )
                .await;
            }
            assert_eq!(
                *calls.lock(),
                [
                    ("z-first", "alice@localhost/a".into()),
                    ("a-second", "alice@localhost/a".into()),
                    ("a-second", "bob@other.localhost/b".into()),
                ]
            );
            router.shutdown().await?;
            Ok(())
        })
    }

    type ContactCall = (&'static str, String, ContactPresenceKind);

    struct RecordingContactObserver {
        name: &'static str,
        fail: bool,
        calls: Arc<PlMutex<Vec<ContactCall>>>,
    }

    impl Extension<GlobalChunkAllocator, RedbStorage> for RecordingContactObserver {
        fn name(&self) -> &'static str {
            self.name
        }

        fn register(
            self: Arc<Self>,
            _: &str,
            slots: &mut Slots<'_, GlobalChunkAllocator, RedbStorage>,
        ) -> Result<(), RegistrationError> {
            slots.contact_presence_observer(self);
            Ok(())
        }
    }

    impl ContactPresenceObserver<GlobalChunkAllocator, RedbStorage> for RecordingContactObserver {
        fn contact_presence<'a>(
            &'a self,
            presence: ContactPresence<'a, GlobalChunkAllocator>,
            _: &'a RedbStorage,
            _: &'a dyn DeliveryHandle<GlobalChunkAllocator>,
        ) -> DeliveryFuture<'a> {
            Box::pin(async move {
                self.calls.lock().push((
                    self.name,
                    presence.account.as_str().into(),
                    presence.kind,
                ));
                if self.fail {
                    Err(DeliveryError)
                } else {
                    Ok(())
                }
            })
        }
    }

    #[test]
    fn contact_presence_observers_keep_host_enable_order_and_continue_after_failure() -> TestResult
    {
        Runtime::new()?.block_on(async {
            let directory = tempfile::tempdir()?;
            let storage = RedbStorage::open(directory.path().join("lonewolf.dat"))?;
            let config = Config::default();
            let calls = Arc::default();
            let mut extensions = Extensions::default();
            for (name, fail) in [("z-first", true), ("a-second", false)] {
                extensions.register(Arc::new(RecordingContactObserver {
                    name,
                    fail,
                    calls: Arc::clone(&calls),
                }))?;
            }
            let router = Router::new(
                Hosts::new(&config.hosts, None)?,
                LocalRouter::new(GlobalChunkAllocator),
            )
            .with_extensions(BTreeMap::from([(
                "localhost".into(),
                extensions.enable_host("localhost", ["z-first", "a-second"])?,
            )]));
            let handle = router.handle();
            let work = WorkGroup::new().handle();
            let stage = Stage {
                router: &handle,
                storage: &storage,
                allocator: &GlobalChunkAllocator,
                work: &work,
            };
            let mut arena = Arena::try_new(Default::default())?;
            let stanza = Stanza::builder_in(
                StanzaType::Presence(PresenceType::Unavailable),
                StanzaNamespace::Client,
                &mut arena,
            )
            .build()?;
            let stanza = RoutedStanza::from_parts(stanza, arena);
            let observed = account("alice@localhost")?;
            let unobserved = account("alice@other.localhost")?;
            for (kind, expected) in [
                (
                    PresenceType::Available,
                    Some(ContactPresenceKind::Available),
                ),
                (
                    PresenceType::Unavailable,
                    Some(ContactPresenceKind::Unavailable),
                ),
                (PresenceType::Error, Some(ContactPresenceKind::Error)),
                (PresenceType::Probe, None),
                (PresenceType::Subscribe, None),
                (PresenceType::Subscribed, None),
                (PresenceType::Unsubscribe, None),
                (PresenceType::Unsubscribed, None),
            ] {
                assert_eq!(observed_presence_kind(&handle, &observed, kind), expected);
                assert_eq!(observed_presence_kind(&handle, &unobserved, kind), None);
            }
            for account in [&observed, &unobserved] {
                contact_presence(&stage, account, ContactPresenceKind::Unavailable, &stanza).await;
            }
            assert_eq!(
                *calls.lock(),
                ["z-first", "a-second"].map(|name| (
                    name,
                    "alice@localhost".into(),
                    ContactPresenceKind::Unavailable
                ))
            );
            router.shutdown().await?;
            Ok(())
        })
    }
}
