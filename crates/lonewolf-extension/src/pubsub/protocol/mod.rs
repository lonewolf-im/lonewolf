// SPDX-License-Identifier: Apache-2.0

use std::mem;
use std::num::NonZeroU32;

use lonewolf_storage::StorageErrorKind;
use lonewolf_util::arena::{Arena, ArenaRead, ChunkAllocator, HandleError};
use lonewolf_xmpp::stanza::data_form::{self, boolean};
use lonewolf_xmpp::stanza::{
    ApplicationCondition, BuildError, Element, ElementRef, NodeRef, StanzaErrorCondition,
    StanzaErrorText, XML_NAMESPACE, rsm,
};

use super::{
    AccessModel, ConfigChange, ERRORS_NAMESPACE, NAMESPACE, NODE_CONFIG_FORM_TYPE, OWNER_NAMESPACE,
    PUBLISH_OPTIONS_FORM_TYPE, Profile,
};
use crate::delivery::{Failure, FailureKind, HandlerError};
use crate::iq::XmlSpace;

/// The most items that one reply holds, and that one request names.
pub(super) const MAX_REPLY_ITEMS: usize = 1_024;

/// What a `<pubsub/>` request asks for.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Action {
    Publish,
    Retract,
    Items,
    Create,
    Subscribe,
    Unsubscribe,
    Subscriptions,
    Affiliations,
    Options,
    DefaultOptions,
    Configure,
    DefaultConfiguration,
    Delete,
    Purge,
    ManageSubscriptions,
    ManageAffiliations,
}

impl Action {
    fn named(namespace: &str, name: &str) -> Option<Self> {
        Some(match (namespace, name) {
            (NAMESPACE, "publish") => Self::Publish,
            (NAMESPACE, "retract") => Self::Retract,
            (NAMESPACE, "items") => Self::Items,
            (NAMESPACE, "create") => Self::Create,
            (NAMESPACE, "subscribe") => Self::Subscribe,
            (NAMESPACE, "unsubscribe") => Self::Unsubscribe,
            (NAMESPACE, "subscriptions") => Self::Subscriptions,
            (NAMESPACE, "affiliations") => Self::Affiliations,
            (NAMESPACE, "options") => Self::Options,
            (NAMESPACE, "default") => Self::DefaultOptions,
            (OWNER_NAMESPACE, "configure") => Self::Configure,
            (OWNER_NAMESPACE, "default") => Self::DefaultConfiguration,
            (OWNER_NAMESPACE, "delete") => Self::Delete,
            (OWNER_NAMESPACE, "purge") => Self::Purge,
            (OWNER_NAMESPACE, "subscriptions") => Self::ManageSubscriptions,
            (OWNER_NAMESPACE, "affiliations") => Self::ManageAffiliations,
            _ => return None,
        })
    }
}

/// A `<pubsub/>` element with its one action, whose content is not read yet.
pub struct Envelope<'a, R: ArenaRead> {
    pubsub: ElementRef<'a, R>,
    action: Action,
    element: ElementRef<'a, R>,
    /// The `<publish-options/>` next to a `<publish/>`.
    options: Option<ElementRef<'a, R>>,
    /// The `<configure/>` after a `<create/>`.
    configure: Option<ElementRef<'a, R>>,
    /// An `<options/>` follows the `<subscribe/>`.
    has_subscription_options: bool,
}

pub enum Request<'a, R: ArenaRead> {
    Publish(Publish<'a, R>),
    Retract(Retract<'a>),
    Items(Items<'a>),
    Create(Create<'a>),
    Configure(Configure<'a>),
    DefaultConfiguration,
    Delete { node: &'a str },
    Purge { node: &'a str },
    Subscribe(Subscription<'a>),
    Unsubscribe(Subscription<'a>),
}

pub struct Publish<'a, R: ArenaRead> {
    pub node: &'a str,
    /// None when the service must generate the id.
    pub item: Option<&'a str>,
    pub payload: ElementRef<'a, R>,
    /// The language and the space directive that the elements around the payload declare.
    pub lang: Option<&'a str>,
    pub space: Option<XmlSpace>,
    pub options: ConfigChange,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Retract<'a> {
    pub node: &'a str,
    pub item: &'a str,
    pub notify: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Items<'a> {
    pub node: &'a str,
    pub max_items: Option<NonZeroU32>,
    /// The wanted items, each once, or none to ask for the newest ones.
    pub ids: Vec<&'a str>,
    pub paging: Option<rsm::Request<'a>>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Create<'a> {
    pub node: &'a str,
    /// The settings that differ from the default configuration.
    pub change: ConfigChange,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Configure<'a> {
    pub node: &'a str,
    /// None asks for the form to fill in.
    pub form: Option<ConfigForm>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Subscription<'a> {
    pub node: &'a str,
    /// The subscribed address as the requester wrote it.
    pub jid: &'a str,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConfigForm {
    Submit(ConfigChange),
    Cancel,
}

impl<'a, R: ArenaRead> Envelope<'a, R> {
    /// Finds the action of the request, and refuses an element of its namespace that does not go with it.
    pub fn read(pubsub: ElementRef<'a, R>) -> Result<Self, Refusal> {
        let namespace = pubsub.namespace();
        let (mut action, mut options, mut configure) = (None, None, None);
        let mut has_subscription_options = false;
        for node in pubsub.children()? {
            let NodeRef::Element(child) = node? else {
                continue;
            };
            if child.namespace() != namespace {
                continue;
            }
            let misplaced = match (namespace, child.name()) {
                (NAMESPACE, "publish-options") => options.replace(child).is_some(),
                // XEP-0060 section 8.1.3 fixes the order of these two elements.
                (NAMESPACE, "configure") => action.is_none() || configure.replace(child).is_some(),
                (NAMESPACE, "options") if matches!(action, Some((Action::Subscribe, _))) => {
                    mem::replace(&mut has_subscription_options, true)
                }
                (_, name) => {
                    let named = Action::named(namespace, name).ok_or(Refusal::Malformed)?;
                    action.replace((named, child)).is_some()
                }
            };
            if misplaced {
                return Err(Refusal::Malformed);
            }
        }
        let (action, element) = action.ok_or(Refusal::Malformed)?;
        if (options.is_some() && action != Action::Publish)
            || (configure.is_some() && action != Action::Create)
        {
            return Err(Refusal::Malformed);
        }
        Ok(Self {
            pubsub,
            action,
            element,
            options,
            configure,
            has_subscription_options,
        })
    }

    pub fn action(&self) -> Action {
        self.action
    }

    /// Reads the content of the action. The caller checks that the action fits the type of its stanza.
    pub fn request(self, profile: &Profile) -> Result<Request<'a, R>, Refusal> {
        let missing = match self.action {
            Action::Publish => return self.publish(profile).map(Request::Publish),
            Action::Retract => return self.retract().map(Request::Retract),
            Action::Items => return self.items().map(Request::Items),
            Action::Create => return self.create(profile).map(Request::Create),
            Action::Configure => return self.configure(profile).map(Request::Configure),
            Action::DefaultConfiguration => return Ok(Request::DefaultConfiguration),
            Action::Delete => {
                let node = required_node(&self.element)?;
                return Ok(Request::Delete { node });
            }
            Action::Purge => {
                let node = required_node(&self.element)?;
                return Ok(Request::Purge { node });
            }
            Action::Subscriptions => &const { unsupported("retrieve-subscriptions") },
            Action::Affiliations => &const { unsupported("retrieve-affiliations") },
            Action::Options => &const { unsupported("subscription-options") },
            Action::Subscribe if self.has_subscription_options => {
                &const { unsupported("subscription-options") }
            }
            Action::Subscribe => return self.subscription().map(Request::Subscribe),
            Action::Unsubscribe => return self.subscription().map(Request::Unsubscribe),
            Action::DefaultOptions => &const { unsupported("retrieve-default-sub") },
            Action::ManageSubscriptions => &const { unsupported("manage-subscriptions") },
            Action::ManageAffiliations => &const { unsupported("modify-affiliations") },
        };
        Err(Refusal::Unsupported(missing))
    }

    fn publish(self, profile: &Profile) -> Result<Publish<'a, R>, Refusal> {
        let node = required_node(&self.element)?;
        let mut items = items(&self.element)?.into_iter();
        let item = items.next().ok_or(Refusal::ItemRequired)?;
        if items.next().is_some() {
            return Err(Refusal::TooManyItems);
        }
        let options = match &self.options {
            Some(options) => {
                let form = data_form(options)?.ok_or(Refusal::Malformed)?;
                submitted(
                    &form,
                    PUBLISH_OPTIONS_FORM_TYPE,
                    profile.access_models_of(node),
                )?
            }
            None => ConfigChange::default(),
        };
        let around = [&item, &self.element, &self.pubsub];
        Ok(Publish {
            node,
            item: named(&item, "id")?,
            payload: payload(&item)?,
            lang: nearest("lang", around)?,
            space: nearest("space", around)?.map(XmlSpace::from_attribute),
            options,
        })
    }

    fn retract(self) -> Result<Retract<'a>, Refusal> {
        let node = required_node(&self.element)?;
        let items = items(&self.element)?;
        let [item] = items.as_slice() else {
            return Err(Refusal::ItemRequired);
        };
        if elements(item)?.next().is_some() {
            return Err(Refusal::ItemRequired);
        }
        let notify = match self.element.attribute("notify", "")? {
            Some(notify) => boolean(notify).ok_or(Refusal::Malformed)?,
            None => false,
        };
        Ok(Retract {
            node,
            item: named(item, "id")?.ok_or(Refusal::ItemRequired)?,
            notify,
        })
    }

    fn items(self) -> Result<Items<'a>, Refusal> {
        let node = required_node(&self.element)?;
        let max_items = match self.element.attribute("max_items", "")? {
            Some(count) => Some(count.parse().map_err(|_| Refusal::Malformed)?),
            None => None,
        };
        let mut ids = Vec::new();
        for item in items(&self.element)? {
            ids.push(named(&item, "id")?.ok_or(Refusal::Malformed)?);
        }
        ids.sort_unstable();
        ids.dedup();
        if ids.len() > MAX_REPLY_ITEMS {
            return Err(Refusal::TooManyIds);
        }
        let paging = rsm::Request::parse(&self.pubsub).map_err(|condition| match condition {
            StanzaErrorCondition::InternalServerError => Refusal::Internal,
            _ => Refusal::Malformed,
        })?;
        Ok(Items {
            node,
            max_items,
            ids,
            paging,
        })
    }

    fn create(self, profile: &Profile) -> Result<Create<'a>, Refusal> {
        let node = named(&self.element, "node")?.ok_or(Refusal::InstantNode)?;
        let form = match &self.configure {
            Some(configure) if configure.attribute("node", "")?.is_some() => {
                return Err(Refusal::Malformed);
            }
            Some(configure) => data_form(configure)?,
            None => None,
        };
        let change = match form {
            Some(form) => submitted(&form, NODE_CONFIG_FORM_TYPE, profile.access_models_of(node))?,
            None => ConfigChange::default(),
        };
        Ok(Create { node, change })
    }

    fn configure(self, profile: &Profile) -> Result<Configure<'a>, Refusal> {
        let node = required_node(&self.element)?;
        let form = match data_form(&self.element)? {
            Some(form) if form.attribute("type", "")? == Some("cancel") => Some(ConfigForm::Cancel),
            Some(form) => Some(ConfigForm::Submit(submitted(
                &form,
                NODE_CONFIG_FORM_TYPE,
                profile.access_models_of(node),
            )?)),
            None => None,
        };
        Ok(Configure { node, form })
    }

    fn subscription(self) -> Result<Subscription<'a>, Refusal> {
        Ok(Subscription {
            node: required_node(&self.element)?,
            jid: self
                .element
                .attribute("jid", "")?
                .ok_or(Refusal::InvalidJid)?,
        })
    }
}

fn elements<'a, 'e, R: ArenaRead>(
    parent: &'e ElementRef<'a, R>,
) -> Result<
    impl Iterator<Item = Result<ElementRef<'a, R>, HandleError>> + use<'a, 'e, R>,
    HandleError,
> {
    Ok(parent.children()?.filter_map(|node| match node {
        Ok(NodeRef::Element(element)) => Some(Ok(element)),
        Ok(NodeRef::Text(_)) => None,
        Err(error) => Some(Err(error)),
    }))
}

fn items<'a, R: ArenaRead>(
    parent: &ElementRef<'a, R>,
) -> Result<Vec<ElementRef<'a, R>>, HandleError> {
    elements(parent)?
        .filter(|child| {
            child.as_ref().map_or(true, |child| {
                child.name() == "item" && child.namespace() == NAMESPACE
            })
        })
        .collect()
}

/// An attribute that names a node or an item. An empty name counts as a missing one.
fn named<'a, R: ArenaRead>(
    element: &ElementRef<'a, R>,
    attribute: &str,
) -> Result<Option<&'a str>, HandleError> {
    Ok(element
        .attribute(attribute, "")?
        .filter(|name| !name.is_empty()))
}

fn required_node<'a, R: ArenaRead>(element: &ElementRef<'a, R>) -> Result<&'a str, Refusal> {
    named(element, "node")?.ok_or(Refusal::NodeRequired)
}

/// The value of an `xml` attribute on the first element that has it.
fn nearest<'a, R: ArenaRead>(
    attribute: &str,
    elements: [&ElementRef<'a, R>; 3],
) -> Result<Option<&'a str>, HandleError> {
    for element in elements {
        if let Some(value) = element.attribute(attribute, XML_NAMESPACE)? {
            return Ok(Some(value));
        }
    }
    Ok(None)
}

/// The one element that an item holds. Text next to it would be lost, so it makes the payload invalid.
fn payload<'a, R: ArenaRead>(item: &ElementRef<'a, R>) -> Result<ElementRef<'a, R>, Refusal> {
    let (mut payload, mut text) = (None, false);
    for node in item.children()? {
        match node? {
            NodeRef::Element(element) => {
                if payload.replace(element).is_some() {
                    return Err(Refusal::InvalidPayload);
                }
            }
            NodeRef::Text(value) => {
                text |= !value.trim_matches([' ', '\t', '\r', '\n']).is_empty();
            }
        }
    }
    match payload {
        Some(_) if text => Err(Refusal::InvalidPayload),
        Some(payload) => Ok(payload),
        None => Err(Refusal::PayloadRequired),
    }
}

/// The one data form that an element holds.
fn data_form<'a, R: ArenaRead>(
    parent: &ElementRef<'a, R>,
) -> Result<Option<ElementRef<'a, R>>, Refusal> {
    let mut form = None;
    for child in elements(parent)? {
        let child = child?;
        if child.name() == "x"
            && child.namespace() == data_form::NAMESPACE
            && form.replace(child).is_some()
        {
            return Err(Refusal::Malformed);
        }
    }
    Ok(form)
}

fn submitted<R: ArenaRead>(
    form: &ElementRef<'_, R>,
    form_type: &str,
    access_models: &[AccessModel],
) -> Result<ConfigChange, Refusal> {
    if form.attribute("type", "")? != Some("submit") {
        return Err(Refusal::Malformed);
    }
    ConfigChange::read(form, form_type, access_models)
}

/// Answers a publish with the id of its item.
pub(super) fn published_in<A: ChunkAllocator>(
    node: &str,
    item: &str,
    arena: &mut Arena<A>,
) -> Result<Element, BuildError> {
    let item = Element::builder_in("item", NAMESPACE, arena)?
        .attribute("id", "", item)?
        .build()?;
    let publish = Element::builder_in("publish", NAMESPACE, arena)?
        .attribute("node", "", node)?
        .child(item)?
        .build()?;
    Element::builder_in("pubsub", NAMESPACE, arena)?
        .child(publish)?
        .build()
}

pub(super) fn item_in<A: ChunkAllocator>(
    id: &str,
    payload: Element,
    arena: &mut Arena<A>,
) -> Result<Element, BuildError> {
    Element::builder_in("item", NAMESPACE, arena)?
        .attribute("id", "", id)?
        .child(payload)?
        .build()
}

/// Answers a retrieval with `items` in their order and the paging element, if any.
pub(super) fn retrieved_in<A: ChunkAllocator>(
    node: &str,
    items: impl Iterator<Item = Element>,
    set: Option<Element>,
    arena: &mut Arena<A>,
) -> Result<Element, BuildError> {
    let mut list = Element::builder_in("items", NAMESPACE, arena)?.attribute("node", "", node)?;
    for item in items {
        list = list.child(item)?;
    }
    let list = list.build()?;
    let mut pubsub = Element::builder_in("pubsub", NAMESPACE, arena)?.child(list)?;
    if let Some(set) = set {
        pubsub = pubsub.child(set)?;
    }
    pubsub.build()
}

/// Answers with the configuration form of `node`, or with the default one when there is no node.
pub(super) fn configuration_in<A: ChunkAllocator>(
    node: Option<&str>,
    form: Element,
    arena: &mut Arena<A>,
) -> Result<Element, BuildError> {
    let configuration = match node {
        Some(node) => Element::builder_in("configure", OWNER_NAMESPACE, arena)?
            .attribute("node", "", node)?
            .child(form)?
            .build()?,
        None => Element::builder_in("default", OWNER_NAMESPACE, arena)?
            .child(form)?
            .build()?,
    };
    Element::builder_in("pubsub", OWNER_NAMESPACE, arena)?
        .child(configuration)?
        .build()
}

pub(super) fn subscribed_in<A: ChunkAllocator>(
    node: &str,
    jid: &str,
    arena: &mut Arena<A>,
) -> Result<Element, BuildError> {
    let subscription = Element::builder_in("subscription", NAMESPACE, arena)?
        .attribute("node", "", node)?
        .attribute("jid", "", jid)?
        .attribute("subscription", "", "subscribed")?
        .build()?;
    Element::builder_in("pubsub", NAMESPACE, arena)?
        .child(subscription)?
        .build()
}

/// Why the service does not perform a request.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Refusal {
    Malformed,
    NodeRequired,
    /// A creation that leaves the choice of the node id to the service.
    InstantNode,
    ItemRequired,
    PayloadRequired,
    InvalidPayload,
    /// An `xml:space` value other than `default` and `preserve` applies to the payload.
    InvalidSpace,
    /// A publish with several items.
    TooManyItems,
    /// A retrieval that names more items than one reply holds.
    TooManyIds,
    PayloadTooBig {
        limit: usize,
    },
    /// The payload has more elements, attributes or depth than the server handles.
    PayloadTooComplex,
    /// An id or the configuration of a node is longer than storage takes.
    TooLong,
    /// A configuration field that is unknown, repeated or invalid.
    UnacceptableConfig,
    UnsupportedAccessModel,
    /// Holds the condition that names the missing feature.
    Unsupported(&'static ApplicationCondition),
    /// Paging in a direction other than backwards.
    UnsupportedPaging,
    /// The requester cannot subscribe this address.
    InvalidJid,
    NotSubscribed,
    TooManySubscriptions,
    Forbidden,
    PresenceRequired,
    NotInRosterGroup,
    ClosedNode,
    NodeMissing,
    NodeExists,
    ItemMissing,
    PreconditionNotMet,
    NodeLimit {
        limit: usize,
    },
    ByteLimit {
        limit: usize,
    },
    /// The reply does not fit the memory that one reply may use.
    ReplyTooComplex,
    /// The named items take more to find than the server reads for one request.
    NamedTooLarge,
    /// The server has no memory left for the request now.
    Overloaded,
    Internal,
    Storage {
        kind: StorageErrorKind,
        operation: &'static str,
    },
}

const fn pubsub_condition(name: &'static str) -> ApplicationCondition {
    ApplicationCondition {
        name,
        namespace: ERRORS_NAMESPACE,
        attribute: None,
    }
}

const fn unsupported(feature: &'static str) -> ApplicationCondition {
    ApplicationCondition {
        attribute: Some(("feature", feature)),
        ..pubsub_condition("unsupported")
    }
}

impl From<HandleError> for Refusal {
    fn from(_: HandleError) -> Self {
        Self::Internal
    }
}

impl From<Refusal> for HandlerError {
    fn from(refusal: Refusal) -> Self {
        if let Refusal::Storage { kind, operation } = refusal {
            return Self::Internal {
                condition: StanzaErrorCondition::InternalServerError,
                failure: Failure {
                    kind: FailureKind::Storage(kind),
                    operation,
                },
            };
        }
        let condition = refusal.condition();
        let text = refusal.text();
        match refusal.application() {
            Some(application) => Self::Application {
                condition,
                application,
                text,
            },
            None => Self::Described { condition, text },
        }
    }
}

impl Refusal {
    pub(super) const fn corrupt(operation: &'static str) -> Self {
        Self::Storage {
            kind: StorageErrorKind::CorruptData,
            operation,
        }
    }

    const fn condition(self) -> StanzaErrorCondition {
        match self {
            Self::Malformed
            | Self::NodeRequired
            | Self::ItemRequired
            | Self::PayloadRequired
            | Self::InvalidPayload
            | Self::InvalidSpace
            | Self::InvalidJid => StanzaErrorCondition::BadRequest,
            Self::TooManyItems | Self::ClosedNode => StanzaErrorCondition::NotAllowed,
            Self::InstantNode
            | Self::TooManyIds
            | Self::PayloadTooBig { .. }
            | Self::TooLong
            | Self::UnacceptableConfig
            | Self::UnsupportedAccessModel => StanzaErrorCondition::NotAcceptable,
            Self::PayloadTooComplex
            | Self::NodeLimit { .. }
            | Self::ByteLimit { .. }
            | Self::ReplyTooComplex
            | Self::NamedTooLarge
            | Self::Overloaded => StanzaErrorCondition::ResourceConstraint,
            Self::Unsupported(_) | Self::UnsupportedPaging => {
                StanzaErrorCondition::FeatureNotImplemented
            }
            Self::Forbidden => StanzaErrorCondition::Forbidden,
            Self::PresenceRequired | Self::NotInRosterGroup => StanzaErrorCondition::NotAuthorized,
            Self::NodeMissing | Self::ItemMissing => StanzaErrorCondition::ItemNotFound,
            Self::NodeExists | Self::PreconditionNotMet => StanzaErrorCondition::Conflict,
            Self::NotSubscribed => StanzaErrorCondition::UnexpectedRequest,
            Self::TooManySubscriptions => StanzaErrorCondition::PolicyViolation,
            Self::Internal | Self::Storage { .. } => StanzaErrorCondition::InternalServerError,
        }
    }

    /// The condition that XEP-0060 adds.
    const fn application(self) -> Option<&'static ApplicationCondition> {
        Some(match self {
            Self::NodeRequired | Self::InstantNode => {
                &const { pubsub_condition("nodeid-required") }
            }
            Self::ItemRequired => &const { pubsub_condition("item-required") },
            Self::PayloadRequired => &const { pubsub_condition("payload-required") },
            Self::InvalidPayload => &const { pubsub_condition("invalid-payload") },
            Self::TooManyItems => &const { pubsub_condition("max-items-exceeded") },
            Self::PayloadTooBig { .. } => &const { pubsub_condition("payload-too-big") },
            Self::UnsupportedAccessModel => &const { pubsub_condition("unsupported-access-model") },
            Self::PresenceRequired => &const { pubsub_condition("presence-subscription-required") },
            Self::NotInRosterGroup => &const { pubsub_condition("not-in-roster-group") },
            Self::ClosedNode => &const { pubsub_condition("closed-node") },
            Self::PreconditionNotMet => &const { pubsub_condition("precondition-not-met") },
            Self::InvalidJid => &const { pubsub_condition("invalid-jid") },
            Self::NotSubscribed => &const { pubsub_condition("not-subscribed") },
            Self::TooManySubscriptions => &const { pubsub_condition("too-many-subscriptions") },
            Self::Unsupported(missing) => missing,
            _ => return None,
        })
    }

    const fn text(self) -> StanzaErrorText {
        StanzaErrorText::Static(match self {
            Self::NodeRequired | Self::InstantNode => "Name the node of the request.",
            Self::ItemRequired => "Name one item of the node.",
            Self::PayloadRequired => "Include one payload element in the item.",
            Self::InvalidPayload => "An item can contain only one payload element.",
            Self::InvalidSpace => {
                "An item payload must use an xml:space value of default or preserve."
            }
            Self::TooManyItems => "Publish one item at a time.",
            Self::TooManyIds => {
                return StanzaErrorText::Limit {
                    prefix: "A request can name at most ",
                    max: MAX_REPLY_ITEMS,
                    suffix: " items. Ask for the rest in another request.",
                };
            }
            Self::PayloadTooBig { limit } => {
                return StanzaErrorText::Limit {
                    prefix: "The item payload exceeds the ",
                    max: limit,
                    suffix: "-byte limit. Publish a smaller payload.",
                };
            }
            Self::PayloadTooComplex => {
                "The item payload has too many elements, attributes or escaped characters. Simplify the payload."
            }
            Self::TooLong => {
                "The node name, the item name or the node configuration is too long. Use a shorter value."
            }
            Self::UnacceptableConfig => {
                "The node configuration has an unknown, repeated or invalid field."
            }
            Self::UnsupportedAccessModel => {
                "The service does not support this access model. Use one that the configuration form offers."
            }
            Self::NodeExists => "The node already exists. Configure it or choose another name.",
            Self::UnsupportedPaging => {
                "Items can be paged only from the newest to the oldest. Use the before element."
            }
            Self::PreconditionNotMet => {
                "The node has another configuration than the request requires."
            }
            Self::NodeLimit { limit } => {
                return StanzaErrorText::Limit {
                    prefix: "The service is limited to ",
                    max: limit,
                    suffix: " nodes. Remove a node before adding another one.",
                };
            }
            Self::ByteLimit { limit } => {
                return StanzaErrorText::Limit {
                    prefix: "The service is limited to ",
                    max: limit,
                    suffix: " bytes. Remove items or publish a smaller payload.",
                };
            }
            Self::InvalidJid => "Subscribe your own address, with or without a resource.",
            Self::NotSubscribed => "This address has no subscription to the node.",
            Self::TooManySubscriptions => "The node takes no more subscriptions. Try again later.",
            Self::ReplyTooComplex => {
                "The items have too many elements for one reply. Ask for fewer items."
            }
            Self::NamedTooLarge => {
                "The named items are too large to find in one request. Name fewer items."
            }
            _ => return self.condition().default_text(),
        })
    }
}

#[cfg(test)]
mod tests;
