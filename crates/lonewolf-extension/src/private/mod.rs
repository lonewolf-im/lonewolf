// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::sync::Arc;

use lonewolf_storage::account::AccountKey;
use lonewolf_storage::private::{
    PrivateXmlChange, PrivateXmlEntry, PrivateXmlError, PrivateXmlQuota, PrivateXmlReads,
    PrivateXmlWrites,
};
use lonewolf_storage::{Storage, StorageErrorKind};
use lonewolf_util::arena::{Arena, ArenaError, ArenaRead, ChunkAllocator};
use lonewolf_xmpp::stanza::{
    BuildError, Element, ElementRef, NodeRef, StanzaErrorCondition, StanzaErrorText, XML_NAMESPACE,
};
use serde::Deserialize;

use crate::bookmarks::{Link, PrivateBookmarks, is_legacy_list};
use crate::delivery::{Failure, FailureKind, HandlerError, HostLookup};
use crate::detached::{self, EncodeError, Inherited};
use crate::discovery::DiscoScope;
use crate::gates::{Gates, Turn};
use crate::iq::{
    IqDestinationRule, IqError, IqFuture, IqHandler, IqReply, IqRequest, IqRequestKey,
    IqRequestType, IqRoute, IqScope, PlannedSet, PreparedSet, XmlSpace,
};
use crate::pep::ListPlan;
use crate::{
    Effects, Extension, ExtensionFactory, ExtensionFuture, HostOptions, OptionsError,
    RegistrationError, Slots,
};

pub const NAME: &str = "private";
pub const NAMESPACE: &str = "jabber:iq:private";

const STREAM_NAMESPACE: &str = "http://etherx.jabber.org/streams";

pub struct PrivateFactory<A, S> {
    link: Arc<Link<A, S>>,
}

impl<A, S> Default for PrivateFactory<A, S> {
    fn default() -> Self {
        Self::linked(Arc::default())
    }
}

impl<A, S> PrivateFactory<A, S> {
    pub(crate) fn linked(link: Arc<Link<A, S>>) -> Self {
        Self { link }
    }
}

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
struct PrivateOptions {
    max_items: NonZeroUsize,
    max_bytes: NonZeroUsize,
}

impl Default for PrivateOptions {
    fn default() -> Self {
        let quota = PrivateXmlQuota::default();
        Self {
            max_items: quota.max_items,
            max_bytes: quota.max_bytes,
        }
    }
}

impl<A: ChunkAllocator, S: Storage> ExtensionFactory<A, S> for PrivateFactory<A, S> {
    fn name(&self) -> &'static str {
        NAME
    }

    fn build(&self, hosts: &[HostOptions<'_>]) -> Result<Arc<dyn Extension<A, S>>, OptionsError> {
        let mut quotas = BTreeMap::new();
        for host in hosts {
            if let Some(options) = host.parse::<PrivateOptions>()? {
                quotas.insert(
                    host.domain.into(),
                    PrivateXmlQuota {
                        max_items: options.max_items,
                        max_bytes: options.max_bytes,
                    },
                );
            }
        }
        self.link.store_private(hosts);
        Ok(Arc::new(Private {
            quotas,
            link: Arc::clone(&self.link),
            saves: Arc::default(),
        }))
    }
}

struct Private<A, S> {
    quotas: BTreeMap<Box<str>, PrivateXmlQuota>,
    link: Arc<Link<A, S>>,
    /// Lets one save of an account at a time wait for the write transaction, so that the writes of others never wait
    /// for all of its sessions.
    saves: Arc<Gates>,
}

impl<A, S> Private<A, S> {
    fn quota(&self, owner: &AccountKey) -> PrivateXmlQuota {
        self.quotas.get(owner.domain()).copied().unwrap_or_default()
    }
}

impl<A: ChunkAllocator, S: Storage> Extension<A, S> for Private<A, S> {
    fn name(&self) -> &'static str {
        NAME
    }

    fn register(
        self: Arc<Self>,
        _host: &str,
        slots: &mut Slots<'_, A, S>,
    ) -> Result<(), RegistrationError> {
        for kind in [IqRequestType::Get, IqRequestType::Set] {
            slots.iq(
                IqRoute {
                    scope: IqScope::Account,
                    kind,
                    namespace: NAMESPACE,
                    name: "query",
                },
                self.clone(),
            )?;
            slots.iq_destination(
                IqRequestKey {
                    kind,
                    namespace: NAMESPACE,
                    name: "query",
                },
                IqDestinationRule::SenderBare,
            )?;
        }
        slots.disco_feature(DiscoScope::Server, NAMESPACE);
        Ok(())
    }
}

impl<A: ChunkAllocator, S: Storage> IqHandler<A, S> for Private<A, S> {
    fn get<'a>(
        &'a self,
        request: IqRequest<'a, A>,
        transaction: &'a S::Read,
        response: &'a mut Arena<A>,
    ) -> IqFuture<'a, A> {
        Box::pin(async move {
            let result = async {
                let owner = owner(&request)?;
                let mut elements = elements(&request.payload)?;
                let element = match (elements.pop(), elements.is_empty()) {
                    (Some(element), true) => element,
                    (Some(_), false) => {
                        return Err(described(StanzaErrorCondition::BadRequest, MULTIPLE));
                    }
                    (None, _) => {
                        return Err(described(StanzaErrorCondition::NotAcceptable, NO_ELEMENT));
                    }
                };
                let bookmarks = self
                    .link
                    .bookmarks(owner.domain())
                    .filter(|_| is_legacy_list(&element));
                let child = match bookmarks {
                    Some(bookmarks) => bookmarks.read(&owner, transaction, response).await?,
                    None => stored(&owner, &element, transaction, response).await?,
                };
                let query = Element::builder_in("query", NAMESPACE, response)
                    .and_then(|builder| builder.child(child))
                    .and_then(|builder| builder.build())
                    .map_err(build_error)?;
                Ok(IqReply::new(Some(query), Effects::none()))
            }
            .await;
            result.map_err(IqError::without_payload)
        })
    }

    fn get_missing_account(
        &self,
        _request: IqRequest<'_, A>,
        _response: &mut Arena<A>,
    ) -> Result<Option<Element>, IqError> {
        Err(IqError::without_payload(
            StanzaErrorCondition::ServiceUnavailable.into(),
        ))
    }

    fn prepare_set<'a, 'f>(
        &'a self,
        request: IqRequest<'a, A>,
        storage: &'f S,
        _hosts: &'f dyn HostLookup,
        response: &'f mut Arena<A>,
    ) -> ExtensionFuture<'f, Result<PreparedSet<'a, A, S>, IqError>>
    where
        'a: 'f,
    {
        Box::pin(async move {
            self.prepare(request, storage, response)
                .await
                .map_err(IqError::without_payload)
        })
    }
}

impl<A: ChunkAllocator, S: Storage> Private<A, S> {
    async fn prepare<'a>(
        &'a self,
        request: IqRequest<'a, A>,
        storage: &S,
        scratch: &mut Arena<A>,
    ) -> Result<PreparedSet<'a, A, S>, HandlerError> {
        let owner = owner(&request)?;
        let quota = self.quota(&owner);
        // A set that waits holds nothing but its request.
        let turn = self.saves.wait(&owner).await;
        let snapshot = storage
            .begin_read()
            .await
            .map_err(|error| failure(error.kind(), "private_xml_begin_read"))?;
        let elements = elements(&request.payload)?;
        if elements.is_empty() {
            return Err(described(StanzaErrorCondition::NotAcceptable, NO_ELEMENT));
        }
        let stored = snapshot
            .private_xml_entries(&owner)
            .await
            .map_err(|error| storage_error(error, "private_xml_read"))?;
        let documents = documents(elements, &stored, inherited(&request)?, quota, scratch).await?;
        let list =
            match self.link.bookmarks(owner.domain()).zip(list(&request)?) {
                Some((bookmarks, element)) => bookmarks
                    .plan(&owner, &element, &snapshot)
                    .await?
                    .map(|plan| PlannedList {
                        bookmarks,
                        element,
                        plan,
                    }),
                None => None,
            };
        if list.is_none() && are_stored(&owner, &changes(&documents), &snapshot).await {
            return Ok(PreparedSet::Unchanged);
        }
        Ok(PreparedSet::Planned(Box::new(Save {
            request,
            owner,
            quota,
            documents,
            list,
            turn,
        })))
    }
}

/// An element that changes, with the document to store or `None` to remove it.
type Changed<'a, A> = (ElementRef<'a, Arena<A>>, Option<String>);

struct Save<'a, A: ChunkAllocator, S: Storage> {
    request: IqRequest<'a, A>,
    owner: AccountKey,
    quota: PrivateXmlQuota,
    documents: Vec<Changed<'a, A>>,
    /// Set when the bookmark list of the request changes the bookmarks.
    list: Option<PlannedList<'a, A, S>>,
    turn: Turn,
}

struct PlannedList<'a, A: ChunkAllocator, S: Storage> {
    bookmarks: &'a dyn PrivateBookmarks<A, S>,
    element: ElementRef<'a, Arena<A>>,
    plan: ListPlan,
}

impl<A: ChunkAllocator, S: Storage> PlannedSet<A, S> for Save<'_, A, S> {
    fn apply<'a>(
        self: Box<Self>,
        transaction: &'a mut S::Write,
        hosts: &'a dyn HostLookup,
        _response: &'a mut Arena<A>,
    ) -> IqFuture<'a, A>
    where
        Self: 'a,
    {
        Box::pin(async move {
            let Self {
                request,
                owner,
                quota,
                documents,
                list,
                turn,
            } = *self;
            let Effects {
                accounts, deliver, ..
            } = match list {
                Some(PlannedList {
                    bookmarks,
                    element,
                    plan,
                }) => bookmarks
                    .replace(&owner, &request, &element, plan, transaction, hosts)
                    .await
                    .map_err(IqError::without_payload)?,
                None => Effects::none(),
            };
            transaction
                .update_private_xml(&owner, &changes(&documents), quota)
                .await
                .map_err(|error| IqError::without_payload(write_error(error, quota)))?;
            let effects = Effects::new(accounts, move |delivery| {
                // The effects follow the commit, so the next save of the account finds this one stored.
                drop(turn);
                deliver(delivery)
            });
            Ok(IqReply::new(None, effects))
        })
    }
}

fn changes<'a, A: ChunkAllocator>(documents: &'a [Changed<'_, A>]) -> Vec<PrivateXmlChange<'a>> {
    documents
        .iter()
        .map(|(element, document)| PrivateXmlChange {
            namespace: element.namespace(),
            name: element.name(),
            xml: document.as_deref(),
        })
        .collect()
}

const NO_ELEMENT: &str =
    "Include one child element with its own namespace in the private XML query.";
const RESERVED: &str = "Private XML cannot use an empty or reserved namespace, such as one that starts with jabber: or http://jabber.org/.";
const TEXT: &str = "A private XML query can contain only child elements.";
const MULTIPLE: &str = "Request one private XML element at a time.";
const SPACE: &str = "Private XML must use an xml:space value of default or preserve.";

fn owner<A: ChunkAllocator>(request: &IqRequest<'_, A>) -> Result<AccountKey, HandlerError> {
    if request.target != request.sender.bare() {
        return Err(StanzaErrorCondition::Forbidden.into());
    }
    AccountKey::try_from(request.target)
        .map_err(|_| HandlerError::from(StanzaErrorCondition::InternalServerError))
}

fn elements<'a, R: ArenaRead>(
    query: &ElementRef<'a, R>,
) -> Result<Vec<ElementRef<'a, R>>, HandlerError> {
    let mut elements = Vec::new();
    for node in query.children().map_err(|_| internal())? {
        match node.map_err(|_| internal())? {
            NodeRef::Text(text) => {
                if !text
                    .bytes()
                    .all(|byte| matches!(byte, b' ' | b'\t' | b'\r' | b'\n'))
                {
                    return Err(described(StanzaErrorCondition::BadRequest, TEXT));
                }
            }
            NodeRef::Element(element) => {
                if reserved(element.namespace()) {
                    return Err(described(StanzaErrorCondition::NotAcceptable, RESERVED));
                }
                elements.push(element);
            }
        }
    }
    Ok(elements)
}

/// The last bookmark list of a set, which is the one that stays stored. An empty one counts too, because it removes the
/// bookmarks even when no list is stored.
fn list<'a, A: ChunkAllocator>(
    request: &IqRequest<'a, A>,
) -> Result<Option<ElementRef<'a, Arena<A>>>, HandlerError> {
    let elements = elements(&request.payload)?;
    Ok(elements.into_iter().rfind(is_legacy_list))
}

#[cfg(test)]
thread_local! {
    static NAMESPACES_READ: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Keeps the last element with each name and namespace, in reverse order.
fn last_elements<'a, R: ArenaRead>(elements: Vec<ElementRef<'a, R>>) -> Vec<ElementRef<'a, R>> {
    // The same address and length mean the same text, so a shared declaration is read only once.
    let mut addresses = BTreeMap::new();
    let mut namespaces = BTreeMap::new();
    let mut seen = BTreeSet::new();
    elements
        .into_iter()
        .rev()
        .filter(|element| {
            let namespace = element.namespace();
            let id = *addresses
                .entry((namespace.as_ptr(), namespace.len()))
                .or_insert_with(|| {
                    #[cfg(test)]
                    NAMESPACES_READ.with(|total| total.set(total.get() + 1));
                    let next = namespaces.len();
                    *namespaces.entry(namespace).or_insert(next)
                });
            seen.insert((element.name(), id))
        })
        .collect()
}

/// Pairs each element that changes with its document, or with `None` to remove it.
///
/// Fails as soon as the documents together cannot fit, whatever they replace, and in the end when storage would refuse
/// them.
async fn documents<'a, A: ChunkAllocator>(
    elements: Vec<ElementRef<'a, Arena<A>>>,
    stored: &[PrivateXmlEntry],
    inherited: Inherited<'_>,
    quota: PrivateXmlQuota,
    scratch: &mut Arena<A>,
) -> Result<Vec<Changed<'a, A>>, HandlerError> {
    let before = stored.iter().fold((0, 0usize), |(items, bytes), entry| {
        (items + 1, bytes.saturating_add(entry.bytes))
    });
    let mut after = before;
    // An account above a lowered quota can still store what does not make it grow.
    let mut items = quota.max_items.get().max(before.0);
    let mut bytes = quota.max_bytes.get().max(before.1);
    let stored = stored
        .iter()
        .map(|entry| ((&*entry.name, &*entry.namespace), entry.bytes))
        .collect::<BTreeMap<_, _>>();
    let mut documents = Vec::new();
    for element in last_elements(elements) {
        let key = (element.name(), element.namespace());
        let replaced = stored.get(&key);
        if let Some(bytes) = replaced {
            after = (after.0 - 1, after.1 - bytes);
        }
        if is_empty(&element)? {
            if replaced.is_some() {
                documents.push((element, None));
            }
            continue;
        }
        items = items.checked_sub(1).ok_or_else(|| quota_error(quota))?;
        let document = detached::encode(&element, inherited, bytes, None, scratch, |root| {
            (root.name(), root.namespace()) == key
        })
        .await
        .map_err(|error| encode_error(error, quota))?;
        bytes -= document.len();
        after = (after.0 + 1, after.1.saturating_add(document.len()));
        documents.push((element, Some(document)));
    }
    if !quota.allows(before, after) {
        return Err(quota_error(quota));
    }
    Ok(documents)
}

fn reserved(namespace: &str) -> bool {
    namespace.is_empty()
        || namespace.starts_with("jabber:")
        || namespace.starts_with("http://jabber.org/")
        || namespace == "vcard-temp"
        || namespace == STREAM_NAMESPACE
}

fn is_empty<R: ArenaRead>(element: &ElementRef<'_, R>) -> Result<bool, HandlerError> {
    Ok(element
        .attributes()
        .map_err(|_| internal())?
        .next()
        .is_none()
        && element.children().map_err(|_| internal())?.next().is_none())
}

fn inherited<'a, A: ChunkAllocator>(
    request: &IqRequest<'a, A>,
) -> Result<Inherited<'a>, HandlerError> {
    let lang = request
        .payload
        .attribute("lang", XML_NAMESPACE)
        .map_err(|_| internal())?;
    let space = request
        .payload
        .attribute("space", XML_NAMESPACE)
        .map_err(|_| internal())?;
    Ok(Inherited {
        lang: lang.or(request.lang),
        space: space.map(XmlSpace::from_attribute).or(request.space),
    })
}

async fn stored<A: ChunkAllocator, T: PrivateXmlReads>(
    owner: &AccountKey,
    requested: &ElementRef<'_, Arena<A>>,
    transaction: &T,
    response: &mut Arena<A>,
) -> Result<Element, HandlerError> {
    let stored = transaction
        .private_xml(owner, requested.namespace(), requested.name())
        .await
        .map_err(|error| storage_error(error, "private_xml_read"))?;
    match stored {
        Some(stored) => decode(&stored.xml, requested, response).await,
        None => Element::builder_in(requested.name(), requested.namespace(), response)
            .and_then(|builder| builder.build())
            .map_err(build_error),
    }
}

/// Whether every element is stored already as the client sent it, so that saving it again changes nothing.
///
/// Stops at the first difference, so it reads little more than what the client sent. An element that cannot be read can
/// still be replaced.
async fn are_stored<T: PrivateXmlReads>(
    owner: &AccountKey,
    changes: &[PrivateXmlChange<'_>],
    transaction: &T,
) -> bool {
    for change in changes {
        let stored = transaction
            .private_xml(owner, change.namespace, change.name)
            .await;
        if !stored.is_ok_and(|stored| stored.map(|stored| stored.xml).as_deref() == change.xml) {
            return false;
        }
    }
    true
}

async fn decode<A: ChunkAllocator, R: ArenaRead>(
    xml: &str,
    requested: &ElementRef<'_, R>,
    response: &mut Arena<A>,
) -> Result<Element, HandlerError> {
    let corrupt = || failure(StorageErrorKind::CorruptData, "private_xml_decode");
    let bytes = NonZeroUsize::new(xml.len()).ok_or_else(corrupt)?;
    let parsed = detached::parse(xml, bytes).await.map_err(|_| corrupt())?;
    let root = parsed
        .value()
        .resolve(parsed.arena())
        .map_err(|_| corrupt())?;
    if root.name() != requested.name() || root.namespace() != requested.namespace() {
        return Err(corrupt());
    }
    // A document stored before encoding left out the stream namespace still declares it.
    root.clone_without_stream_in(response).map_err(build_error)
}

fn described(condition: StanzaErrorCondition, text: &'static str) -> HandlerError {
    HandlerError::described(condition, StanzaErrorText::Static(text))
}

fn internal() -> HandlerError {
    StanzaErrorCondition::InternalServerError.into()
}

fn quota_error(quota: PrivateXmlQuota) -> HandlerError {
    HandlerError::described(
        StanzaErrorCondition::ResourceConstraint,
        StanzaErrorText::TwoLimits {
            parts: &[
                "Private XML storage for this account is limited to ",
                " elements and ",
                " bytes. Remove stored elements or store less XML.",
            ],
            values: [quota.max_items.get(), quota.max_bytes.get()],
        },
    )
}

fn encode_error(error: EncodeError, quota: PrivateXmlQuota) -> HandlerError {
    match error {
        EncodeError::InvalidSpace | EncodeError::InheritedSpace => {
            described(StanzaErrorCondition::BadRequest, SPACE)
        }
        EncodeError::TooLarge { .. } => quota_error(quota),
        EncodeError::TooManyAttributes => described(
            StanzaErrorCondition::ResourceConstraint,
            "Private XML has too many XML attributes. Reduce the attributes of the stored element.",
        ),
        EncodeError::Build(error) => build_error(error),
        EncodeError::Internal => internal(),
    }
}

fn build_error(error: BuildError) -> HandlerError {
    match error {
        BuildError::Allocation(ArenaError::ArenaLimitExceeded | ArenaError::CapacityOverflow) => {
            described(
                StanzaErrorCondition::ResourceConstraint,
                "Private XML exceeds the XML processing memory limit. Simplify the stored XML.",
            )
        }
        BuildError::Allocation(_) => StanzaErrorCondition::ResourceConstraint.into(),
        BuildError::TreeLimitExceeded => described(
            StanzaErrorCondition::ResourceConstraint,
            "Private XML exceeds the XML tree depth or node limit. Simplify the stored XML.",
        ),
        _ => internal(),
    }
}

fn failure(kind: StorageErrorKind, operation: &'static str) -> HandlerError {
    HandlerError::Internal {
        condition: StanzaErrorCondition::InternalServerError,
        failure: Failure {
            kind: FailureKind::Storage(kind),
            operation,
        },
    }
}

fn write_error(error: PrivateXmlError, quota: PrivateXmlQuota) -> HandlerError {
    match error {
        PrivateXmlError::QuotaExceeded => quota_error(quota),
        error => storage_error(error, "private_xml_write"),
    }
}

fn storage_error(error: PrivateXmlError, operation: &'static str) -> HandlerError {
    match error {
        PrivateXmlError::NoAccount => StanzaErrorCondition::ServiceUnavailable.into(),
        PrivateXmlError::QuotaExceeded => StanzaErrorCondition::ResourceConstraint.into(),
        PrivateXmlError::Storage(error) => failure(error.kind(), operation),
    }
}

#[cfg(test)]
mod tests;
