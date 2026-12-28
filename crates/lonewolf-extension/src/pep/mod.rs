// SPDX-License-Identifier: Apache-2.0

//! Makes every account a personal pubsub service (XEP-0163), whose service key is the account's bare JID.

use std::collections::BTreeMap;
use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::{Arc, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};

use lonewolf_storage::account::{AccountError, AccountKey, AccountReads};
use lonewolf_storage::bookmarks::BookmarkSource;
use lonewolf_storage::pubsub::{PubsubQuota, PubsubReads};
use lonewolf_storage::roster::RosterReads;
use lonewolf_storage::{Storage, StorageError};
use lonewolf_util::arena::{Arena, ArenaRead, ChunkAllocator};
use lonewolf_util::core_dispatcher::yield_to_input;
use lonewolf_xmpp::jid::JidRef;
use lonewolf_xmpp::stanza::{Element, StanzaErrorCondition, StanzaErrorText};
use prometheus_client::collector::Collector;
use serde::Deserialize;

use crate::account::AccountHandler;
use crate::bookmarks::{COMPAT_FEATURE, COMPAT_PEP_FEATURE, LEGACY_NAMESPACE, Link, NATIVE_NODE};
use crate::delivery::{DeliveryFuture, DeliveryHandle, HandlerError, HostLookup};
use crate::discovery::{DiscoScope, Identity};
use crate::gates::Gates;
use crate::iq::{
    IqError, IqFuture, IqHandler, IqReply, IqRequest, IqRequestType, IqRoute, IqScope, PreparedSet,
};
use crate::pubsub::{
    AccessModel, Action, Configure, Context, Envelope, MaxItems, NAMESPACE, NodeConfig,
    OWNER_NAMESPACE, Profile, Publication, Refusal, Request, SendLastItem, Subscribed,
    configuration, configure, create, default_configuration, delete, publish, purge, retract,
    retrieve, subscribe, unsubscribe,
};
use crate::{
    CollectorSource, Deliver, Effects, Extension, ExtensionFactory, ExtensionFuture, HostOptions,
    OptionsError, RegistrationError, Slots, disco, roster,
};

mod conversion;
mod interest;
mod metrics;
mod nodes;
mod notify;
mod operator;
mod requester;

pub(crate) use conversion::ListPlan;
use conversion::{BookmarkImport, ListFault};
use interest::{Directory, InterestSink, Introduction, Observer, Tracked};
use metrics::{Operation, PepCollector, PepMetrics, RequestOutcome};
use notify::{Announcement, Newcomer, Notifier};
pub use operator::{StoredNode, delete_stored_node, stored_nodes};
use requester::{Groups, Relation, groups_for, is_owner, read_request, relate};

pub const NAME: &str = "pep";

const IDENTITY: Identity = Identity {
    category: "pubsub",
    kind: "pep",
    name: None,
};
const PUBLISH_OPTIONS_FEATURE: &str = "http://jabber.org/protocol/pubsub#publish-options";
const ACCOUNT_FEATURES: [&str; 30] = [
    NAMESPACE,
    "http://jabber.org/protocol/pubsub#pubsub-on-a-jid",
    "http://jabber.org/protocol/pubsub#publish",
    "http://jabber.org/protocol/pubsub#auto-create",
    PUBLISH_OPTIONS_FEATURE,
    "http://jabber.org/protocol/pubsub#retrieve-items",
    "http://jabber.org/protocol/pubsub#persistent-items",
    "http://jabber.org/protocol/pubsub#item-ids",
    "http://jabber.org/protocol/pubsub#delete-items",
    "http://jabber.org/protocol/pubsub#retract-items",
    "http://jabber.org/protocol/pubsub#config-node-max",
    "http://jabber.org/protocol/pubsub#subscribe",
    "http://jabber.org/protocol/pubsub#access-open",
    "http://jabber.org/protocol/pubsub#access-presence",
    "http://jabber.org/protocol/pubsub#access-roster",
    "http://jabber.org/protocol/pubsub#access-whitelist",
    "http://jabber.org/protocol/pubsub#rsm",
    "http://jabber.org/protocol/pubsub#create-nodes",
    "http://jabber.org/protocol/pubsub#create-and-configure",
    "http://jabber.org/protocol/pubsub#config-node",
    "http://jabber.org/protocol/pubsub#delete-nodes",
    "http://jabber.org/protocol/pubsub#purge-nodes",
    "http://jabber.org/protocol/pubsub#retrieve-default",
    "http://jabber.org/protocol/pubsub#multi-items",
    "http://jabber.org/protocol/pubsub#auto-subscribe",
    "http://jabber.org/protocol/pubsub#filtered-notifications",
    "http://jabber.org/protocol/pubsub#last-published",
    "http://jabber.org/protocol/pubsub#presence-notifications",
    "http://jabber.org/protocol/pubsub#presence-subscribe",
    COMPAT_PEP_FEATURE,
];
const MAX_NODE_SUBSCRIPTIONS: NonZeroUsize = NonZeroUsize::new(256).unwrap();

pub struct PepFactory<A, S> {
    link: Arc<Link<A, S>>,
}

impl<A, S> Default for PepFactory<A, S> {
    fn default() -> Self {
        Self::linked(Arc::default())
    }
}

impl<A, S> PepFactory<A, S> {
    pub(crate) fn linked(link: Arc<Link<A, S>>) -> Self {
        Self { link }
    }
}

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
struct PepOptions {
    max_nodes: NonZeroUsize,
    max_items: NonZeroU32,
    max_item_bytes: NonZeroUsize,
    max_bytes: NonZeroUsize,
}

impl Default for PepOptions {
    fn default() -> Self {
        Self {
            max_nodes: const { NonZeroUsize::new(128).unwrap() },
            max_items: const { NonZeroU32::new(1_024).unwrap() },
            max_item_bytes: const { NonZeroUsize::new(65_536).unwrap() },
            max_bytes: const { NonZeroUsize::new(4_194_304).unwrap() },
        }
    }
}

impl PepOptions {
    fn profile(&self) -> Profile {
        let defaults = NodeConfig {
            access: AccessModel::Presence,
            roster_groups: Vec::new(),
            persist_items: true,
            max_items: MaxItems::Count(NonZeroU32::MIN),
            send_last_item: SendLastItem::OnSubAndPresence,
            deliver_notifications: true,
            deliver_payloads: true,
            notify_retract: false,
            title: String::new(),
            payload_type: String::new(),
        };
        // Private, so that no client can show the rooms of an account to its contacts.
        let bookmark_list = NodeConfig {
            access: AccessModel::Whitelist,
            ..defaults.clone()
        };
        // The options of XEP-0402 §3.3.
        let bookmarks = NodeConfig {
            max_items: MaxItems::Max,
            send_last_item: SendLastItem::Never,
            ..bookmark_list.clone()
        };
        Profile {
            defaults,
            access_models: &AccessModel::ALL,
            reserved: vec![(NATIVE_NODE, bookmarks), (LEGACY_NAMESPACE, bookmark_list)],
            max_items: self.max_items,
            max_item_bytes: self.max_item_bytes,
            quota: PubsubQuota {
                max_nodes: self.max_nodes,
                max_bytes: self.max_bytes,
                max_subscriptions: MAX_NODE_SUBSCRIPTIONS,
            },
        }
    }
}

impl<A: ChunkAllocator, S: Storage> ExtensionFactory<A, S> for PepFactory<A, S> {
    fn name(&self) -> &'static str {
        NAME
    }

    fn build(&self, hosts: &[HostOptions<'_>]) -> Result<Arc<dyn Extension<A, S>>, OptionsError> {
        let mut profiles = BTreeMap::new();
        for host in hosts {
            let options = host.parse::<PepOptions>()?.unwrap_or_default();
            profiles.insert(host.domain.into(), options.profile());
        }
        let profiles = Arc::new(profiles);
        let metrics = Arc::<PepMetrics>::default();
        let directory = Arc::new(Directory::new(Arc::clone(&metrics)));
        let storage = Arc::<OnceLock<S>>::default();
        let pep = Arc::new(Pep {
            notifier: Arc::new(Notifier::<S>::new(
                Arc::clone(&profiles),
                Arc::clone(&directory),
                Arc::clone(&metrics),
                Arc::clone(&storage),
            )),
            profiles,
            directory,
            metrics,
            storage,
            saves: self.link.saves(),
        });
        self.link.keep_bookmarks(hosts, pep.clone());
        Ok(Arc::new(PepExtension {
            pep,
            link: Arc::clone(&self.link),
        }))
    }
}

/// Holds the link apart from the service, which the link holds.
struct PepExtension<A, S> {
    pep: Arc<Pep<S>>,
    link: Arc<Link<A, S>>,
}

/// The settings of every host that enables the extension.
type Profiles = BTreeMap<Box<str>, Profile>;

/// The bytes of stored payloads that one task goes through before others have their turn.
const WORK_BETWEEN_YIELDS: usize = 32_768;
/// What a small payload costs, because each one takes work whatever its size.
const LEAST_WORK: usize = 1_024;

struct Pace {
    work: usize,
    limit: usize,
}

impl Default for Pace {
    fn default() -> Self {
        Self {
            work: 0,
            limit: WORK_BETWEEN_YIELDS,
        }
    }
}

impl Pace {
    /// Never yields, because every other write of the server waits for a write transaction.
    const fn within_a_write() -> Self {
        Self {
            work: 0,
            limit: usize::MAX,
        }
    }

    async fn spend(&mut self, bytes: usize) {
        self.work += bytes.max(LEAST_WORK);
        if self.work >= self.limit {
            self.work = 0;
            yield_to_input().await;
        }
    }
}

#[derive(Clone)]
struct Pep<S> {
    profiles: Arc<Profiles>,
    directory: Arc<Directory>,
    notifier: Arc<Notifier<S>>,
    metrics: Arc<PepMetrics>,
    /// Set before the server accepts connections.
    storage: Arc<OnceLock<S>>,
    /// The turns of the requests that replace every bookmark of an account.
    saves: Arc<Gates>,
}

impl<S: Storage> CollectorSource for Pep<S> {
    fn collector(&self) -> Box<dyn Collector> {
        Box::new(PepCollector(Arc::clone(&self.metrics)))
    }
}

impl<A: ChunkAllocator, S: Storage> Extension<A, S> for PepExtension<A, S> {
    fn name(&self) -> &'static str {
        NAME
    }

    fn depends(&self) -> &'static [&'static str] {
        &[roster::NAME, disco::NAME]
    }

    fn register(
        self: Arc<Self>,
        host: &str,
        slots: &mut Slots<'_, A, S>,
    ) -> Result<(), RegistrationError> {
        let pep = &self.pep;
        // No destination rule: it would tell a stranger that the request is forbidden instead of hiding the service.
        for namespace in [NAMESPACE, OWNER_NAMESPACE] {
            for kind in [IqRequestType::Get, IqRequestType::Set] {
                slots.iq(
                    IqRoute {
                        scope: IqScope::Account,
                        kind,
                        namespace,
                        name: "pubsub",
                    },
                    pep.clone(),
                )?;
            }
        }
        slots.disco_identity(DiscoScope::Account, IDENTITY);
        for feature in ACCOUNT_FEATURES {
            slots.disco_feature(DiscoScope::Account, feature);
        }
        let mut sources: &[_] = &[BookmarkSource::LegacyNode];
        if self.link.stores_private(host) {
            slots.disco_feature(DiscoScope::Account, COMPAT_FEATURE);
            sources = &[BookmarkSource::PrivateXml, BookmarkSource::LegacyNode];
        }
        slots.session_observer(Arc::new(BookmarkImport {
            pep: pep.clone(),
            sources,
        }));
        slots.disco_identity(DiscoScope::Server, IDENTITY);
        slots.disco_feature(DiscoScope::Server, PUBLISH_OPTIONS_FEATURE);
        let observer = Arc::new(pep.observer());
        slots.session_observer(observer.clone());
        slots.contact_presence_observer(observer.clone());
        slots.account(observer);
        slots.account(pep.clone());
        slots.account_nodes(pep.clone())?;
        slots.collector(pep.clone());
        Ok(())
    }
}

impl<A: ChunkAllocator, S: Storage> InterestSink<A, S> for Pep<S> {
    fn interest_added<'a>(
        &'a self,
        tracked: Tracked<'a>,
        nodes: &'a [&'a str],
        storage: &'a S,
        delivery: &'a dyn DeliveryHandle<A>,
    ) -> DeliveryFuture<'a> {
        Box::pin(async move { self.notifier.catch_up(tracked, nodes, storage, delivery) })
    }
}

impl<A: ChunkAllocator, S: Storage> AccountHandler<A, S> for Pep<S> {
    fn forget_account<'a>(
        &'a self,
        _transaction: &'a mut S::Write,
        account: &'a AccountKey,
        _before: Arc<S::Read>,
        _hosts: &'a dyn HostLookup,
    ) -> ExtensionFuture<'a, Result<Deliver<A>, HandlerError>> {
        Box::pin(async move { Ok(self.notifier.forget(account).await) })
    }
}

/// Why a request gets an error.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Denial {
    /// The requester must not learn whether the account exists.
    Hidden,
    /// The account changes its nodes faster than its subscribers can be notified.
    Behind,
    List(ListFault),
    Refused(Refusal),
}

impl From<Refusal> for Denial {
    fn from(refusal: Refusal) -> Self {
        Self::Refused(refusal)
    }
}

impl From<Denial> for HandlerError {
    fn from(denial: Denial) -> Self {
        match denial {
            Denial::Hidden => StanzaErrorCondition::ServiceUnavailable.into(),
            Denial::Behind => Self::described(
                StanzaErrorCondition::ResourceConstraint,
                StanzaErrorText::Static("Too many notifications of earlier changes are waiting."),
            ),
            Denial::List(fault) => fault.into(),
            Denial::Refused(refusal) => refusal.into(),
        }
    }
}

impl From<Denial> for IqError {
    fn from(denial: Denial) -> Self {
        match denial {
            // The same error, payload included, that the server gives for an account that does not exist.
            Denial::Hidden => StanzaErrorCondition::ServiceUnavailable.into(),
            denial => Self::without_payload(denial.into()),
        }
    }
}

impl Denial {
    fn outcome(self) -> RequestOutcome {
        let refusal = match self {
            Self::Hidden => return RequestOutcome::Hidden,
            Self::Behind => return RequestOutcome::Limit,
            Self::List(fault) => return fault.outcome(),
            Self::Refused(refusal) => refusal,
        };
        match refusal {
            Refusal::Malformed
            | Refusal::NodeRequired
            | Refusal::InstantNode
            | Refusal::ItemRequired
            | Refusal::PayloadRequired
            | Refusal::InvalidPayload
            | Refusal::InvalidSpace
            | Refusal::UnacceptableConfig
            | Refusal::UnsupportedAccessModel
            | Refusal::Unsupported(_)
            | Refusal::UnsupportedPaging
            | Refusal::InvalidJid => RequestOutcome::Invalid,
            Refusal::TooManyItems
            | Refusal::TooManyIds
            | Refusal::PayloadTooBig { .. }
            | Refusal::PayloadTooComplex
            | Refusal::TooLong
            | Refusal::NodeLimit { .. }
            | Refusal::ByteLimit { .. }
            | Refusal::TooManySubscriptions
            | Refusal::ReplyTooComplex
            | Refusal::NamedTooLarge => RequestOutcome::Limit,
            Refusal::Forbidden
            | Refusal::PresenceRequired
            | Refusal::NotInRosterGroup
            | Refusal::ClosedNode
            | Refusal::NodeMissing
            | Refusal::NodeExists
            | Refusal::ItemMissing
            | Refusal::NotSubscribed
            | Refusal::PreconditionNotMet => RequestOutcome::Refused,
            Refusal::Overloaded | Refusal::Internal | Refusal::Storage { .. } => {
                RequestOutcome::Failed
            }
        }
    }
}

struct Answer {
    payload: Option<Element>,
    /// What to send after the commit in the name of the owner.
    news: Option<(AccountKey, News)>,
}

enum News {
    /// The changes of one request, each to another node.
    Changes(Vec<Announcement>),
    Subscription(Newcomer),
}

/// What to send for changes, if anyone hears of them.
fn news_of(
    owner: &AccountKey,
    announcements: impl IntoIterator<Item = Announcement>,
) -> Option<(AccountKey, News)> {
    let announcements: Vec<_> = announcements.into_iter().collect();
    (!announcements.is_empty()).then(|| (owner.clone(), News::Changes(announcements)))
}

fn operation(action: Action) -> Operation {
    match action {
        Action::Publish => Operation::Publish,
        Action::Retract => Operation::Retract,
        Action::Items => Operation::Items,
        Action::Create => Operation::Create,
        Action::Subscribe => Operation::Subscribe,
        Action::Unsubscribe => Operation::Unsubscribe,
        Action::Configure => Operation::Configure,
        Action::DefaultConfiguration => Operation::Default,
        Action::Delete => Operation::Delete,
        Action::Purge => Operation::Purge,
        Action::Subscriptions
        | Action::Affiliations
        | Action::Options
        | Action::DefaultOptions
        | Action::ManageSubscriptions
        | Action::ManageAffiliations => Operation::Other,
    }
}

/// Labels a request that names no single action as `other`.
fn operation_of<R: ArenaRead>(envelope: &Result<Envelope<'_, R>, Refusal>) -> Operation {
    envelope
        .as_ref()
        .map_or(Operation::Other, |envelope| operation(envelope.action()))
}

impl<S: Storage> Pep<S> {
    fn profile(&self, owner: &AccountKey) -> Result<&Profile, Refusal> {
        self.profiles.get(owner.domain()).ok_or(Refusal::Internal)
    }

    fn observer<A: ChunkAllocator>(&self) -> Observer<A, S> {
        Observer::new(
            Arc::clone(&self.directory),
            Arc::new(self.clone()),
            Arc::clone(&self.storage),
        )
    }

    fn answer<A: ChunkAllocator>(
        &self,
        operation: Operation,
        result: Result<Answer, Denial>,
    ) -> Result<IqReply<A>, IqError> {
        let Answer { payload, news } = result.inspect_err(|denial| {
            self.metrics.request(operation, denial.outcome());
        })?;
        let count = move |metrics: &PepMetrics| metrics.request(operation, RequestOutcome::Ok);
        Ok(IqReply::new(payload, self.effects(count, news)))
    }

    fn effects<A: ChunkAllocator>(
        &self,
        count: impl FnOnce(&PepMetrics) + 'static,
        news: Option<(AccountKey, News)>,
    ) -> Effects<A> {
        let pep = self.clone();
        // The turn of the owner keeps the notifications of several sessions in the order of their commits.
        let accounts = match &news {
            Some((owner, News::Changes(_))) => vec![owner.clone()],
            Some((_, News::Subscription(_))) | None => Vec::new(),
        };
        // Effects run only after the commit, so a write that fails to commit is neither counted nor announced.
        Effects::new(accounts, move |delivery| {
            count(&pep.metrics);
            let mut introduction = Introduction::default();
            match news {
                Some((owner, News::Changes(announcements))) => {
                    for announcement in announcements {
                        pep.notifier
                            .announce(&owner, announcement, &mut introduction, delivery);
                    }
                }
                Some((owner, News::Subscription(newcomer))) => {
                    pep.notifier.greet(&owner, newcomer, delivery);
                }
                None => {}
            }
            Box::pin(async move { pep.observer().introduce(introduction, delivery).await })
        })
    }
}

impl<A: ChunkAllocator, S: Storage> IqHandler<A, S> for Pep<S> {
    fn get<'a>(
        &'a self,
        request: IqRequest<'a, A>,
        transaction: &'a S::Read,
        response: &'a mut Arena<A>,
    ) -> IqFuture<'a, A> {
        Box::pin(async move {
            let envelope = Envelope::read(request.payload);
            let operation = operation_of(&envelope);
            let result = async {
                let owner = owner(request.target)?;
                let relation = relate(&owner, request.sender, transaction).await?;
                let profile = self.profile(&owner)?;
                let action = read_request(envelope, IqRequestType::Get, relation, profile)?;
                let groups = match &action {
                    Request::Items(items) => {
                        let node = (profile, items.node);
                        groups_for(&owner, request.sender, relation, node, transaction)
                            .await?
                            .ok_or(Denial::Hidden)?
                    }
                    _ => Groups::new(),
                };
                let groups: Vec<_> = groups.iter().map(|group| &**group).collect();
                let context = Context {
                    service: owner.as_str(),
                    profile,
                    standing: &relation.standing(&groups),
                };
                let payload = match action {
                    Request::Items(items)
                        if relation == Relation::Owner && items.node == LEGACY_NAMESPACE =>
                    {
                        self.retrieve_list(&owner, &items, transaction, response)
                            .await?
                    }
                    Request::Items(items) => {
                        retrieve(&context, &items, transaction, response).await?
                    }
                    Request::Configure(Configure { node, form: None }) => {
                        configuration(&context, node, transaction, response).await?
                    }
                    Request::DefaultConfiguration => default_configuration(&context, response)?,
                    Request::Publish(_)
                    | Request::Retract(_)
                    | Request::Create(_)
                    | Request::Configure(Configure { form: Some(_), .. })
                    | Request::Delete { .. }
                    | Request::Purge { .. }
                    | Request::Subscribe(_)
                    | Request::Unsubscribe(_) => return Err(Refusal::Malformed.into()),
                };
                Ok(Answer {
                    payload: Some(payload),
                    news: None,
                })
            }
            .await;
            self.answer(operation, result)
        })
    }

    fn get_missing_account(
        &self,
        request: IqRequest<'_, A>,
        _response: &mut Arena<A>,
    ) -> Result<Option<Element>, IqError> {
        let operation = operation_of(&Envelope::read(request.payload));
        self.metrics.request(operation, RequestOutcome::Hidden);
        Err(Denial::Hidden.into())
    }

    fn refuse_set<'a>(
        &'a self,
        request: IqRequest<'a, A>,
        storage: &'a S,
        hosts: &'a dyn HostLookup,
    ) -> ExtensionFuture<'a, Result<(), IqError>> {
        Box::pin(async move {
            let refusal = async {
                let owner = owner(request.target).ok()?;
                if is_owner(&owner, request.sender) {
                    return None;
                }
                let snapshot = storage.begin_read().await.ok()?;
                let relation = relate(&owner, request.sender, &snapshot).await.ok()?;
                if relation != Relation::Other {
                    return None;
                }
                let profile = self.profile(&owner).ok()?;
                let envelope = Envelope::read(request.payload);
                let operation = operation_of(&envelope);
                let parties = (&owner, request.sender, relation);
                let denial = authorize_set(parties, envelope, profile, hosts, &snapshot)
                    .await
                    .err()?;
                // The write transaction reports a failed read.
                (denial.outcome() != RequestOutcome::Failed).then_some((operation, denial))
            }
            .await;
            let Some((operation, denial)) = refusal else {
                return Ok(());
            };
            self.metrics.request(operation, denial.outcome());
            Err(denial.into())
        })
    }

    fn prepare_set<'a, 'f>(
        &'a self,
        request: IqRequest<'a, A>,
        storage: &'f S,
        hosts: &'f dyn HostLookup,
        response: &'f mut Arena<A>,
    ) -> ExtensionFuture<'f, Result<PreparedSet<'a, A, S>, IqError>>
    where
        'a: 'f,
    {
        Box::pin(async move {
            let owner = owner(request.target).ok();
            let Some(owner) = owner.filter(|owner| is_owner(owner, request.sender)) else {
                self.refuse_set(request, storage, hosts).await?;
                return Ok(PreparedSet::Unplanned);
            };
            let parties = (publication(&request), request.sessions);
            match self.published_list(&owner, request.payload) {
                Some(list) => {
                    self.prepare_list(owner, parties, list, storage, response)
                        .await
                }
                None => Ok(PreparedSet::Unplanned),
            }
        })
    }

    fn set<'a>(
        &'a self,
        request: IqRequest<'a, A>,
        transaction: &'a mut S::Write,
        hosts: &'a dyn HostLookup,
        response: &'a mut Arena<A>,
    ) -> IqFuture<'a, A> {
        Box::pin(async move {
            let publication = publication(&request);
            let envelope = Envelope::read(request.payload);
            let operation = operation_of(&envelope);
            let result = async {
                let owner = owner(request.target)?;
                let relation = relate(&owner, request.sender, transaction).await?;
                let profile = self.profile(&owner)?;
                let (action, groups) = authorize_set(
                    (&owner, request.sender, relation),
                    envelope,
                    profile,
                    hosts,
                    transaction,
                )
                .await?;
                let groups: Vec<_> = groups.iter().map(|group| &**group).collect();
                let context = Context {
                    service: owner.as_str(),
                    profile,
                    standing: &relation.standing(&groups),
                };
                let mut applied = match action {
                    Request::Subscribe(wanted) => {
                        let Subscribed { payload, newcomer } =
                            subscribe(&context, &wanted, request.sender, transaction, response)
                                .await?;
                        let newcomer =
                            newcomer.map(|jid| Newcomer::new(wanted.node, request.sender, jid));
                        return Ok(Answer {
                            payload: Some(payload),
                            news: newcomer.map(|newcomer| (owner, News::Subscription(newcomer))),
                        });
                    }
                    Request::Unsubscribe(unwanted) => {
                        unsubscribe(&context, &unwanted, request.sender, transaction, response)
                            .await?;
                        return Ok(Answer {
                            payload: None,
                            news: None,
                        });
                    }
                    _ if self.notifier.is_behind(&owner) => return Err(Denial::Behind),
                    // Only a planned publish keeps the bookmarks and their list the same.
                    Request::Publish(wanted)
                        if relation == Relation::Owner && wanted.node == LEGACY_NAMESPACE =>
                    {
                        return Err(Refusal::Internal.into());
                    }
                    Request::Publish(wanted) => {
                        publish(&context, &wanted, publication, transaction, response).await?
                    }
                    Request::Retract(retraction) => {
                        retract(&context, &retraction, transaction).await?
                    }
                    Request::Create(creation) => create(&context, &creation, transaction).await?,
                    Request::Configure(Configure {
                        node,
                        form: Some(form),
                    }) => configure(&context, node, &form, transaction).await?,
                    Request::Delete { node } => delete(&context, node, transaction).await?,
                    Request::Purge { node } => purge(&context, node, transaction).await?,
                    Request::Items(_)
                    | Request::Configure(Configure { form: None, .. })
                    | Request::DefaultConfiguration => return Err(Refusal::Malformed.into()),
                };
                let announcement = self
                    .notifier
                    .prepare(
                        &owner,
                        request.sender.as_str(),
                        &mut applied,
                        transaction,
                        (hosts, Some(request.sessions)),
                    )
                    .await?;
                Ok(Answer {
                    payload: applied.payload,
                    news: news_of(&owner, announcement),
                })
            }
            .await;
            self.answer(operation, result)
        })
    }
}

fn owner(target: JidRef<'_>) -> Result<AccountKey, Refusal> {
    AccountKey::try_from(target).map_err(|_| Refusal::Internal)
}

/// Reads a `set` and refuses every stranger, so that the answer is the same before the write transaction and inside it.
async fn authorize_set<'a, R, T>(
    (owner, sender, relation): (&AccountKey, JidRef<'_>, Relation),
    envelope: Result<Envelope<'a, R>, Refusal>,
    profile: &Profile,
    hosts: &dyn HostLookup,
    transaction: &T,
) -> Result<(Request<'a, R>, Groups), Denial>
where
    R: ArenaRead,
    T: AccountReads + PubsubReads + RosterReads,
{
    // Storage accepts any service key, so only this keeps a late write from outliving the account.
    require_account(owner, transaction).await?;
    let action = read_request(envelope, IqRequestType::Set, relation, profile)?;
    let groups = match &action {
        Request::Subscribe(wanted) => {
            // A session can outlive its account for a moment, and must not leave a subscription behind.
            if hosts.is_local_host(sender.domainpart()) {
                let requester = AccountKey::try_from(sender.bare()).map_err(|_| Denial::Hidden)?;
                require_account(&requester, transaction).await?;
            }
            groups_for(owner, sender, relation, (profile, wanted.node), transaction)
                .await?
                .ok_or(Denial::Hidden)?
        }
        _ => Groups::new(),
    };
    if relation == Relation::Other {
        return Err(Refusal::PresenceRequired.into());
    }
    Ok((action, groups))
}

async fn require_account<T: AccountReads>(
    owner: &AccountKey,
    transaction: &T,
) -> Result<(), Denial> {
    match transaction.account(owner).await {
        Ok(Some(_)) => Ok(()),
        Ok(None) => Err(Denial::Hidden),
        Err(AccountError::Storage(error)) => Err(storage_refusal(&error, "account_read").into()),
        Err(_) => Err(Refusal::Internal.into()),
    }
}

fn publication<'a, A: ChunkAllocator>(request: &IqRequest<'a, A>) -> Publication<'a> {
    Publication {
        publisher: request.sender.as_str(),
        published_at: unix_now(),
        lang: request.lang,
        space: request.space,
    }
}

fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|elapsed| i64::try_from(elapsed.as_secs()).ok())
        .unwrap_or_default()
}

fn storage_refusal(error: &StorageError, operation: &'static str) -> Refusal {
    Refusal::Storage {
        kind: error.kind(),
        operation,
    }
}

#[cfg(test)]
mod tests;
