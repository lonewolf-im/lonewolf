// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::error::Error;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use compio::runtime::Runtime;
use lonewolf_auth::scram::{
    SCRAM_POLICY_ITERATIONS, ScramCredentials, ScramSha1Verifier, ScramVerifier,
};
use lonewolf_extension::blocking::{Blocking, NAME};
use lonewolf_extension::delivery::{DeliveryFuture, DeliveryHandle};
use lonewolf_extension::observer::{ContactPresence, ContactPresenceKind, ContactPresenceObserver};
use lonewolf_extension::presence::{PresenceFuture, PresenceHandler, PresenceRequestType};
use lonewolf_extension::{Extension, Extensions, RegistrationError, Slots};
use lonewolf_storage::account::{AccountKey, AccountWrites, NewAccount};
use lonewolf_storage::blocking::{BlockChange, BlockingWrites};
use lonewolf_storage::roster::{
    RosterItem, RosterJid, RosterQuota, RosterSubscription, RosterWrites, SubscriptionState,
};
use lonewolf_storage::{RedbRead, RedbStorage, Storage, WriteTransaction};
use lonewolf_util::arena::{Arena, GlobalChunkAllocator};
use lonewolf_xmpp::jid::{Jid, JidRef};
use lonewolf_xmpp::stanza::{
    PresenceType, RoutedStanza, Stanza, StanzaErrorCondition, StanzaNamespace, StanzaType,
    error_element_in,
};
use parking_lot::Mutex as PlMutex;
use redb::{Database, ReadableTable, TableDefinition};

use super::super::{Context, dispatch};
use crate::Config;
use crate::component::metrics::ComponentMetrics;
use crate::component::registry::ComponentRegistry;
use crate::delivery::WorkGroup;
use crate::hosts::Hosts;
use crate::router::{MailboxBudget, Router, local::LocalRouter};

struct FailingPresenceFilter(AtomicUsize);

impl Extension<GlobalChunkAllocator, RedbStorage> for FailingPresenceFilter {
    fn name(&self) -> &'static str {
        "failing-presence-filter"
    }

    fn register(
        self: Arc<Self>,
        _: &str,
        slots: &mut Slots<'_, GlobalChunkAllocator, RedbStorage>,
    ) -> Result<(), RegistrationError> {
        slots.presence(PresenceRequestType::Available, self)
    }
}

impl PresenceHandler<GlobalChunkAllocator, RedbStorage> for FailingPresenceFilter {
    fn accepts_presence<'a>(
        &'a self,
        owner: &'a AccountKey,
        contact: JidRef<'a>,
        _: &'a RedbRead,
    ) -> PresenceFuture<'a, bool> {
        Box::pin(async move {
            assert_eq!(owner.as_str(), "bob@localhost");
            assert_eq!(contact.as_str(), "room@muc.localhost");
            self.0.fetch_add(1, Ordering::Relaxed);
            Err(StanzaErrorCondition::InternalServerError.into())
        })
    }
}

#[test]
fn component_roster_filter_failure_is_silent_and_is_not_a_subscription_denial()
-> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        const DOMAIN: &str = "muc.localhost";
        let directory = tempfile::tempdir()?;
        let storage = RedbStorage::open(directory.path().join("state.redb"))?;
        let config = Config::default();
        let components =
            toml::from_str("[domains.'muc.localhost']\nsecret='component-test-secret-0001'")?;
        let metrics = ComponentMetrics::new(1, 1);
        let registry = ComponentRegistry::new(
            &components,
            crate::component::credentials::load(&components)?,
            &config.limits.components,
            Arc::clone(&metrics),
        );
        let mut attachment = registry.attach(DOMAIN).map_err(|_| "attachment")?;
        let filter = Arc::new(FailingPresenceFilter(AtomicUsize::new(0)));
        let mut extensions = Extensions::default();
        extensions.register(filter.clone())?;
        let router = Router::new(
            Hosts::new(&config.hosts, None)?,
            LocalRouter::new(GlobalChunkAllocator),
        )
        .with_extensions(BTreeMap::from([(
            "localhost".into(),
            extensions.enable_host("localhost", [filter.name()])?,
        )]));
        let mut work = WorkGroup::new();
        let context = Context {
            router: router.handle(),
            storage,
            allocator: GlobalChunkAllocator,
            work: work.handle(),
            registry,
            connection_id: attachment.id(),
        };
        let mut arena = Arena::try_new(Default::default())?;
        let from = Jid::parse_in("room@muc.localhost/guest", &mut arena)?;
        let bare = Jid::parse_in("bob@localhost", &mut arena)?;
        let full = Jid::parse_in("bob@localhost/desk", &mut arena)?;
        let owner = AccountKey::try_from(bare.resolve(&arena)?)?;
        let desk = context
            .router
            .register(&owner, Some("desk"), NonZeroUsize::MIN)
            .await?;
        let kind = StanzaType::Presence(PresenceType::Available);
        let available = Stanza::builder_in(kind, StanzaNamespace::Client, &mut arena)
            .from(Some(full))?
            .build()?;
        let rejected = Stanza::builder_in(kind, StanzaNamespace::ComponentAccept, &mut arena)
            .from(Some(from))?
            .to(Some(bare))?
            .build()?;
        let direct = Stanza::builder_in(kind, StanzaNamespace::ComponentAccept, &mut arena)
            .from(Some(from))?
            .to(Some(full))?
            .build()?;
        let [available, rejected, direct] =
            RoutedStanza::from_parts_shared(vec![available, rejected, direct], arena)
                .try_into()
                .map_err(|_| "stanza count")?;
        desk.handle().set_presence(Some(0), available, None).await?;
        dispatch(&context, DOMAIN, rejected)
            .await
            .map_err(|_| "bare presence dispatch")?;
        assert!(desk.take_queued().is_empty());
        assert!(attachment.try_next().is_none());
        assert_eq!(filter.0.load(Ordering::Relaxed), 1);

        dispatch(&context, DOMAIN, direct)
            .await
            .map_err(|_| "full presence dispatch")?;
        let queued = desk.take_queued();
        assert_eq!(queued.len(), 1);
        let delivered = queued[0].stanza.resolve()?;
        assert_eq!(
            delivered.from()?.ok_or("from")?.as_str(),
            "room@muc.localhost/guest"
        );
        assert_eq!(delivered.to()?.ok_or("to")?.as_str(), "bob@localhost/desk");
        assert_eq!(filter.0.load(Ordering::Relaxed), 1);

        let mut root = prometheus_client::registry::Registry::default();
        metrics.register(&mut root);
        let mut output = String::new();
        prometheus_client::encoding::text::encode(&mut output, &root)?;
        let denial_sample = "component_dropped_stanzas_total{reason=\"presence_not_subscribed\"}";
        assert!(!output.lines().any(|line| line.starts_with(denial_sample)));
        drop(desk);
        drop(attachment);
        work.drain().await;
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn component_presence_errors_follow_the_recipient_host_policy() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        const DOMAIN: &str = "muc.localhost";
        let directory = tempfile::tempdir()?;
        let storage = RedbStorage::open(directory.path().join("state.redb"))?;
        let config = Config::default();
        let registry = ComponentRegistry::new(
            &config.components,
            crate::component::credentials::load(&config.components)?,
            &config.limits.components,
            ComponentMetrics::new(1, 1),
        );
        let mut arena = Arena::try_new(Default::default())?;
        let target = Jid::parse_in("bob@localhost/phone", &mut arena)?;
        let peer = Jid::parse_in("room@muc.localhost/guest", &mut arena)?;
        let owner = AccountKey::try_from(target.resolve(&arena)?.bare())?;
        let mut write = storage.begin_write().await?;
        write
            .create_account(NewAccount {
                key: owner.clone(),
                credentials: ScramCredentials::new(ScramVerifier::Sha1(ScramSha1Verifier::new(
                    [1; 16],
                    SCRAM_POLICY_ITERATIONS,
                    [2; 20],
                    [3; 20],
                ))),
            })
            .await?;
        write
            .change_blocklist(
                &owner,
                BlockChange::Block(&[RosterJid::from(peer.resolve(&arena)?)]),
            )
            .await?;
        write.commit().await?;
        let namespace = StanzaNamespace::ComponentAccept;
        let kind = StanzaType::Presence(PresenceType::Error);
        let error = error_element_in(
            namespace,
            StanzaErrorCondition::ServiceUnavailable.into(),
            &mut arena,
        )?;
        let stanza = Stanza::builder_in(kind, namespace, &mut arena)
            .from(Some(peer))?
            .to(Some(target))?
            .child(error)?
            .build()?;
        let stanza = RoutedStanza::from_parts(stanza, arena);
        for names in [&[NAME][..], &[][..]] {
            let mut extensions = Extensions::default();
            extensions.register(Arc::new(Blocking))?;
            let router = Router::new(
                Hosts::new(&config.hosts, None)?,
                LocalRouter::new(GlobalChunkAllocator),
            )
            .with_extensions(BTreeMap::from([(
                "localhost".into(),
                extensions.enable_host("localhost", names.iter().copied())?,
            )]));
            let mut work = WorkGroup::new();
            let context = Context {
                router: router.handle(),
                storage: storage.clone(),
                allocator: GlobalChunkAllocator,
                work: work.handle(),
                registry: registry.clone(),
                connection_id: 1,
            };
            let phone = context
                .router
                .register(&owner, Some("phone"), NonZeroUsize::MIN)
                .await?;
            dispatch(&context, DOMAIN, stanza.clone())
                .await
                .map_err(|_| "component dispatch")?;
            let delivered = phone.take_queued();
            assert_eq!(delivered.len(), usize::from(names.is_empty()));
            if let Some(entry) = delivered.first() {
                assert_eq!(entry.stanza.resolve()?.stanza_type(), kind);
            }
            drop(phone);
            work.drain().await;
            router.shutdown().await?;
        }
        Ok(())
    })
}

#[test]
fn component_unavailable_presence_never_retires_a_resource() -> Result<(), Box<dyn Error>> {
    use crate::router::metrics::MailboxOutcome;
    use lonewolf_extension::roster::Roster;
    use lonewolf_storage::roster::{
        RosterItem, RosterSubscription, RosterWrites, SubscriptionState,
    };

    Runtime::new()?.block_on(async {
        const DOMAIN: &str = "muc.localhost";
        let directory = tempfile::tempdir()?;
        let storage = RedbStorage::open(directory.path().join("state.redb"))?;
        let config = Config::default();
        let registry = ComponentRegistry::new(
            &config.components,
            crate::component::credentials::load(&config.components)?,
            &config.limits.components,
            ComponentMetrics::new(1, 1),
        );
        let mut arena = Arena::try_new(Default::default())?;
        let target = Jid::parse_in("bob@localhost", &mut arena)?;
        let peer = Jid::parse_in("room@muc.localhost/guest", &mut arena)?;
        let contact = Jid::parse_in("room@muc.localhost", &mut arena)?;
        let owner = AccountKey::try_from(target.resolve(&arena)?)?;
        let mut write = storage.begin_write().await?;
        write
            .create_account(NewAccount {
                key: owner.clone(),
                credentials: ScramCredentials::new(ScramVerifier::Sha1(
                    ScramSha1Verifier::new([1; 16], SCRAM_POLICY_ITERATIONS, [2; 20], [3; 20]),
                )),
            })
            .await?;
        write
            .put_roster_item(
                &owner,
                &RosterItem {
                    jid: RosterJid::from(contact.resolve(&arena)?),
                    name: None,
                    groups: Vec::new(),
                    subscription: RosterSubscription {
                        state: SubscriptionState::To,
                        pending_out: false,
                        approved: false,
                    },
                },
                Default::default(),
            )
            .await?;
        write.commit().await?;
        let stanza = Stanza::builder_in(
            StanzaType::Presence(PresenceType::Unavailable),
            StanzaNamespace::ComponentAccept,
            &mut arena,
        )
        .from(Some(peer))?
        .to(Some(target))?
        .build()?;
        let stanza = RoutedStanza::from_parts(stanza, arena);
        let roster = Arc::new(Roster::default());
        let mut extensions = Extensions::default();
        extensions.register(roster.clone())?;
        let router = Router::new(
            Hosts::new(&config.hosts, None)?,
            LocalRouter::new(GlobalChunkAllocator)
                .with_mailbox_budget(MailboxBudget::entries(48, 64)),
        )
        .with_extensions(BTreeMap::from([(
            "localhost".into(),
            extensions.enable_host("localhost", ["roster"])?,
        )]));
        let mut work = WorkGroup::new();
        let context = Context {
            router: router.handle(),
            storage,
            allocator: GlobalChunkAllocator,
            work: work.handle(),
            registry,
            connection_id: 1,
        };
        let desk = context
            .router
            .register(&owner, Some("desk"), NonZeroUsize::MIN)
            .await?;
        desk.handle()
            .set_presence(
                Some(0),
                parsed("<presence from='bob@localhost/desk'/>").await?,
                None,
            )
            .await?;
        for _ in 0..48 {
            context
                .router
                .route_full(parsed("<message to='bob@localhost/desk'/>").await?)
                .await?;
        }
        for _ in 48..64 {
            context
                .router
                .route_presence(
                    parsed("<presence type='unavailable' from='bob@localhost/tablet' to='bob@localhost'/>").await?,
                )
                .await?;
        }
        dispatch(&context, DOMAIN, stanza)
            .await
            .map_err(|_| "component dispatch")?;
        assert!(desk.liveness().is_alive());
        assert_eq!(desk.take_queued().len(), 64);
        assert_eq!(
            context
                .router
                .metrics()
                .mailbox_rejections(MailboxOutcome::Dropped),
            1
        );
        drop(desk);
        work.drain().await;
        router.shutdown().await?;
        Ok(())
    })
}

struct PresenceWitness(PlMutex<Vec<ContactPresenceKind>>);

impl Extension<GlobalChunkAllocator, RedbStorage> for PresenceWitness {
    fn name(&self) -> &'static str {
        "presence-witness"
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

impl ContactPresenceObserver<GlobalChunkAllocator, RedbStorage> for PresenceWitness {
    fn contact_presence<'a>(
        &'a self,
        presence: ContactPresence<'a, GlobalChunkAllocator>,
        _: &'a RedbStorage,
        _: &'a dyn DeliveryHandle<GlobalChunkAllocator>,
    ) -> DeliveryFuture<'a> {
        Box::pin(async move {
            assert_eq!(presence.account.as_str(), "bob@localhost");
            self.0.lock().push(presence.kind);
            Ok(())
        })
    }
}

struct AcceptingPresenceFilter;

impl Extension<GlobalChunkAllocator, RedbStorage> for AcceptingPresenceFilter {
    fn name(&self) -> &'static str {
        "accepting-presence-filter"
    }

    fn register(
        self: Arc<Self>,
        _: &str,
        slots: &mut Slots<'_, GlobalChunkAllocator, RedbStorage>,
    ) -> Result<(), RegistrationError> {
        slots.presence(PresenceRequestType::Available, self)
    }
}

impl PresenceHandler<GlobalChunkAllocator, RedbStorage> for AcceptingPresenceFilter {}

struct Observed {
    delivered: Vec<StanzaType>,
    failed_checks: usize,
    kinds: Vec<ContactPresenceKind>,
}

async fn send_each_kind(
    storage: &RedbStorage,
    extensions: &[&'static str],
) -> Result<Observed, Box<dyn Error>> {
    const DOMAIN: &str = "muc.localhost";
    let config = Config::default();
    let filter = Arc::new(FailingPresenceFilter(AtomicUsize::new(0)));
    let witness = Arc::new(PresenceWitness(PlMutex::default()));
    let mut catalog = Extensions::default();
    catalog.register(filter.clone())?;
    catalog.register(Arc::new(AcceptingPresenceFilter))?;
    catalog.register(witness.clone())?;
    let router = Router::new(
        Hosts::new(&config.hosts, None)?,
        LocalRouter::new(GlobalChunkAllocator),
    )
    .with_extensions(BTreeMap::from([(
        "localhost".into(),
        catalog.enable_host("localhost", extensions.iter().copied())?,
    )]));
    let mut work = WorkGroup::new();
    let context = Context {
        router: router.handle(),
        storage: storage.clone(),
        allocator: GlobalChunkAllocator,
        work: work.handle(),
        registry: ComponentRegistry::new(
            &config.components,
            crate::component::credentials::load(&config.components)?,
            &config.limits.components,
            ComponentMetrics::new(1, 1),
        ),
        connection_id: 1,
    };
    let desk = context
        .router
        .register(&bob()?, Some("desk"), NonZeroUsize::MIN)
        .await?;
    desk.handle()
        .set_presence(
            Some(0),
            parsed("<presence from='bob@localhost/desk'/>").await?,
            None,
        )
        .await?;
    for tail in [
        "to='bob@localhost'/>",
        "to='bob@localhost/desk'/>",
        "to='bob@localhost' type='unavailable'/>",
        "to='bob@localhost/desk' type='error'><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></presence>",
        "to='bob@localhost' type='subscribe'/>",
        "to='bob@localhost' type='unsubscribed'/>",
        "to='bob@localhost' type='probe'/>",
    ] {
        let stanza = parsed(&format!("<presence from='room@muc.localhost/guest' {tail}")).await?;
        dispatch(&context, DOMAIN, stanza)
            .await
            .map_err(|_| "component dispatch")?;
    }
    let delivered = desk
        .take_queued()
        .iter()
        .map(|entry| entry.stanza.resolve().map(|view| view.stanza_type()))
        .collect::<Result<Vec<_>, _>>()?;
    drop(desk);
    work.drain().await;
    router.shutdown().await?;
    Ok(Observed {
        delivered,
        failed_checks: filter.0.load(Ordering::Relaxed),
        kinds: std::mem::take(&mut *witness.0.lock()),
    })
}

fn bob() -> Result<AccountKey, Box<dyn Error>> {
    let mut arena = Arena::try_new(Default::default())?;
    let jid = Jid::parse_in("bob@localhost", &mut arena)?;
    Ok(AccountKey::try_from(jid.resolve(&arena)?)?)
}

async fn put_contact(
    storage: &RedbStorage,
    state: SubscriptionState,
) -> Result<(), Box<dyn Error>> {
    let mut arena = Arena::try_new(Default::default())?;
    let contact = Jid::parse_in("room@muc.localhost", &mut arena)?;
    let mut write = storage.begin_write().await?;
    write
        .put_roster_item(
            &bob()?,
            &RosterItem {
                jid: RosterJid::from(contact.resolve(&arena)?),
                name: None,
                groups: Vec::new(),
                subscription: RosterSubscription {
                    state,
                    ..Default::default()
                },
            },
            RosterQuota::default(),
        )
        .await?;
    write.commit().await?;
    Ok(())
}

async fn create_bob(storage: &RedbStorage) -> Result<(), Box<dyn Error>> {
    let mut write = storage.begin_write().await?;
    write
        .create_account(NewAccount {
            key: bob()?,
            credentials: ScramCredentials::new(ScramVerifier::Sha1(ScramSha1Verifier::new(
                [1; 16],
                SCRAM_POLICY_ITERATIONS,
                [2; 20],
                [3; 20],
            ))),
        })
        .await?;
    write.commit().await?;
    Ok(())
}

const DELIVERED: [StanzaType; 6] = [
    StanzaType::Presence(PresenceType::Available),
    StanzaType::Presence(PresenceType::Available),
    StanzaType::Presence(PresenceType::Unavailable),
    StanzaType::Presence(PresenceType::Error),
    StanzaType::Presence(PresenceType::Subscribe),
    StanzaType::Presence(PresenceType::Unsubscribed),
];

#[test]
fn component_presence_is_observed_only_when_accepted_from_a_subscribed_contact()
-> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let directory = tempfile::tempdir()?;
        let storage = RedbStorage::open(directory.path().join("state.redb"))?;
        create_bob(&storage).await?;
        let accepting = ["accepting-presence-filter", "presence-witness"];
        for (state, subscribed) in [
            (None, false),
            (Some(SubscriptionState::None), false),
            (Some(SubscriptionState::From), false),
            (Some(SubscriptionState::To), true),
            (Some(SubscriptionState::Both), true),
        ] {
            if let Some(state) = state {
                put_contact(&storage, state).await?;
            }
            let observed = send_each_kind(&storage, &accepting).await?;
            let kinds: &[ContactPresenceKind] = if subscribed {
                &[
                    ContactPresenceKind::Available,
                    ContactPresenceKind::Available,
                    ContactPresenceKind::Unavailable,
                    ContactPresenceKind::Error,
                ]
            } else {
                &[]
            };
            assert_eq!(observed.kinds, kinds, "{state:?}");
            assert_eq!(observed.delivered, DELIVERED, "{state:?}");
        }

        let observed =
            send_each_kind(&storage, &["failing-presence-filter", "presence-witness"]).await?;
        assert!(observed.kinds.is_empty());
        assert_eq!(observed.failed_checks, 4);
        assert_eq!(observed.delivered, DELIVERED[1..]);

        let observed = send_each_kind(&storage, &["presence-witness"]).await?;
        assert!(observed.kinds.is_empty());
        assert_eq!(observed.delivered, DELIVERED);
        Ok(())
    })
}

#[test]
fn component_presence_from_an_unreadable_contact_is_delivered_but_not_observed()
-> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("state.redb");
        let storage = RedbStorage::open(&path)?;
        create_bob(&storage).await?;
        put_contact(&storage, SubscriptionState::Both).await?;
        drop(storage);

        let items: TableDefinition<&str, &[u8]> = TableDefinition::new("lonewolf_roster_items");
        let database = Database::open(&path)?;
        let write = database.begin_write()?;
        {
            let mut table = write.open_table(items)?;
            let key = table.first()?.ok_or("roster item")?.0.value().to_owned();
            table.insert(key.as_str(), [u8::MAX].as_slice())?;
        }
        write.commit()?;
        drop(database);

        let storage = RedbStorage::open(&path)?;
        let observed =
            send_each_kind(&storage, &["accepting-presence-filter", "presence-witness"]).await?;
        assert!(observed.kinds.is_empty());
        assert_eq!(observed.delivered, DELIVERED);
        Ok(())
    })
}

async fn parsed(xml: &str) -> Result<RoutedStanza<GlobalChunkAllocator>, Box<dyn Error>> {
    Ok(RoutedStanza::from_parsed(
        crate::retention_fixtures::parse(xml, GlobalChunkAllocator).await?,
    ))
}
