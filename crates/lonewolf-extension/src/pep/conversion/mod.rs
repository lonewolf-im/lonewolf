// SPDX-License-Identifier: Apache-2.0

//! Keeps the bookmark list in the private XML of an account and its native bookmarks the same (XEP-0402 §5.3). The
//! native node is the only store of rooms, and the list is a view of it.
//!
//! Never log a list, a room or what a room holds, because bookmarks can name private rooms and hold their passwords.

use std::collections::{HashMap, HashSet};
use std::mem::take;

use lonewolf_storage::account::AccountKey;
use lonewolf_storage::private::{PrivateXmlError, PrivateXmlReads};
use lonewolf_storage::pubsub::{MAX_PUBSUB_ITEM_ID_BYTES, PubsubReads, StoredPubsubItem};
use lonewolf_storage::{Storage, StorageErrorKind};
use lonewolf_util::arena::{Arena, ChunkAllocator, GlobalChunkAllocator};
use lonewolf_xmpp::parser::Parsed;
use lonewolf_xmpp::stanza::{
    ApplicationCondition, Element, ElementRef, StanzaErrorCondition, StanzaErrorText,
};

use super::metrics::{BookmarkChange, LegacyOperation, LegacyOutcome, Method, PepMetrics};
use super::{Denial, Pace, Pep, RequestOutcome, news_of, storage_refusal, unix_now};
use crate::bookmarks::{
    Bookmark, Change, LEGACY_ELEMENT, LEGACY_NAMESPACE, ListError, NATIVE_NODE, NativePayload,
    PrivateBookmarks, is_legacy_list, legacy_changes, legacy_view, native_payload, read_legacy,
    read_native,
};
use crate::delivery::{HandlerError, HostLookup};
use crate::detached::Unreadable;
use crate::iq::IqRequest;
use crate::pubsub::{
    Applied, Context, ERRORS_NAMESPACE, Edit, Profile, Refusal, Standing, build_refusal, edit,
    every_item, item_limit, parse_payload, unreadable,
};
use crate::{Effects, ExtensionFuture};

mod node;

pub(super) use node::ListItem;

type Document = Parsed<Element, GlobalChunkAllocator>;

const ITEM_DECODE: &str = "pubsub_item_decode";

/// A payload of this size stays within the limits of a parser, however many elements it has.
const READABLE_BYTES: usize = 65_536;

static INVALID_PAYLOAD: ApplicationCondition = ApplicationCondition {
    name: "invalid-payload",
    namespace: ERRORS_NAMESPACE,
    attribute: None,
};

/// What is wrong with a bookmark list.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ListFault {
    /// Something else that a client publishes to the node of the list.
    NotAList,
    MissingAddress,
    TooManyRooms {
        limit: usize,
    },
    AddressTooLong,
    RoomTooBig {
        limit: usize,
    },
    /// The whole list does not fit the memory of one reply.
    TooBig,
}

impl From<ListFault> for Denial {
    fn from(fault: ListFault) -> Self {
        Self::List(fault)
    }
}

impl From<ListError> for Denial {
    fn from(error: ListError) -> Self {
        match error {
            ListError::MissingAddress => ListFault::MissingAddress.into(),
            ListError::NotALegacyList => ListFault::NotAList.into(),
            ListError::Access(_) => Refusal::Internal.into(),
        }
    }
}

impl From<ListFault> for HandlerError {
    fn from(fault: ListFault) -> Self {
        let limit = |prefix, max, suffix| {
            Self::described(
                StanzaErrorCondition::ResourceConstraint,
                StanzaErrorText::Limit {
                    prefix,
                    max,
                    suffix,
                },
            )
        };
        match fault {
            ListFault::NotAList => Self::Application {
                condition: StanzaErrorCondition::BadRequest,
                application: &INVALID_PAYLOAD,
                text: StanzaErrorText::Static(
                    "The node holds a bookmark list. Publish a storage element with the namespace storage:bookmarks.",
                ),
            },
            ListFault::MissingAddress => Self::described(
                StanzaErrorCondition::BadRequest,
                StanzaErrorText::Static("Give each bookmarked room an address."),
            ),
            ListFault::TooManyRooms { limit: max } => limit(
                "The bookmark list is limited to ",
                max,
                " rooms. Remove rooms before adding another one.",
            ),
            ListFault::AddressTooLong => limit(
                "The address of a bookmarked room is limited to ",
                MAX_PUBSUB_ITEM_ID_BYTES,
                " bytes.",
            ),
            ListFault::RoomTooBig { limit: max } => limit(
                "A bookmark exceeds the ",
                max,
                "-byte limit. Use a shorter name, nickname or password.",
            ),
            ListFault::TooBig => Self::described(
                StanzaErrorCondition::ResourceConstraint,
                StanzaErrorText::Static(
                    "The bookmark list is too large for one reply. Remove bookmarks first.",
                ),
            ),
        }
    }
}

impl ListFault {
    pub(super) fn outcome(self) -> RequestOutcome {
        match self {
            Self::NotAList | Self::MissingAddress => RequestOutcome::Invalid,
            Self::TooManyRooms { .. }
            | Self::AddressTooLong
            | Self::RoomTooBig { .. }
            | Self::TooBig => RequestOutcome::Limit,
        }
    }
}

/// A native item with the fields that a list shows.
struct Room<'a> {
    id: &'a str,
    payload: NativePayload<'a>,
    name: Option<Box<str>>,
    autojoin: bool,
    nick: Option<Box<str>>,
    password: Option<Box<str>>,
}

impl<'a> Room<'a> {
    async fn load(item: &'a StoredPubsubItem) -> Result<Self, Refusal> {
        let payload = NativePayload::read(&item.payload)
            .map_err(|error| unreadable(error.into(), ITEM_DECODE))?;
        let fields = parse_payload(&payload.shared_fields())
            .await
            .map_err(|error| unreadable(error, ITEM_DECODE))?;
        let Bookmark {
            name,
            autojoin,
            nick,
            password,
            ..
        } = read_native(&item.id, &fields.value().resolve(fields.arena())?)?;
        let [name, nick, password] = [name, nick, password].map(|field| field.map(Box::from));
        Ok(Self {
            id: &item.id,
            payload,
            name,
            autojoin,
            nick,
            password,
        })
    }

    /// The bytes of what a list shows of the room.
    fn text_len(&self) -> usize {
        let fields = [&self.name, &self.nick, &self.password];
        let fields = fields.into_iter().flatten().map(|field| field.len());
        self.id.len() + fields.sum::<usize>()
    }

    fn bookmark(&self) -> Bookmark<'_> {
        Bookmark {
            jid: self.id,
            name: self.name.as_deref(),
            autojoin: self.autojoin,
            nick: self.nick.as_deref(),
            password: self.password.as_deref(),
        }
    }
}

impl<A: ChunkAllocator, S: Storage> PrivateBookmarks<A, S> for Pep<S> {
    fn read<'a>(
        &'a self,
        owner: &'a AccountKey,
        transaction: &'a S::Read,
        response: &'a mut Arena<A>,
    ) -> ExtensionFuture<'a, Result<Element, HandlerError>> {
        Box::pin(async move {
            let list = async {
                let view = View {
                    context: self.owned(owner)?,
                    stored: stored_list(owner, transaction).await?,
                };
                view.build_in(transaction, |_| Ok(()), response).await
            };
            let list = list.await;
            let outcome = list
                .as_ref()
                .map_or_else(|denial| denial.outcome().into(), |_| LegacyOutcome::Ok);
            self.metrics
                .legacy_request(Method::PrivateXml, LegacyOperation::Read, outcome);
            list.map_err(HandlerError::from)
        })
    }

    fn plan<'a>(
        &'a self,
        owner: &'a AccountKey,
        list: &'a ElementRef<'a, Arena<A>>,
        snapshot: &'a S::Read,
    ) -> ExtensionFuture<'a, Result<Option<ListPlan>, HandlerError>> {
        Box::pin(async move {
            let plan = self
                .plan_list(owner, list, ListPlan::default(), snapshot, Pace::default())
                .await
                .map_err(|denial| self.refuse_list(denial))?;
            if plan.changes_a_room() {
                return Ok(Some(plan));
            }
            count_list(Method::PrivateXml, plan.tally, &self.metrics);
            Ok(None)
        })
    }

    fn replace<'a>(
        &'a self,
        owner: &'a AccountKey,
        request: &'a IqRequest<'a, A>,
        list: &'a ElementRef<'a, Arena<A>>,
        plan: ListPlan,
        transaction: &'a mut S::Write,
        hosts: &'a dyn HostLookup,
    ) -> ExtensionFuture<'a, Result<Effects<A>, HandlerError>> {
        Box::pin(async move {
            let changes = async {
                let publisher = request.sender.as_str();
                let (mut applied, tally) = self
                    .replace_rooms(owner, publisher, list, plan, transaction)
                    .await?;
                let routing = (hosts, request.sessions);
                let announcement = self
                    .notifier
                    .prepare(owner, publisher, &mut applied, transaction, routing)
                    .await?;
                let count =
                    move |metrics: &PepMetrics| count_list(Method::PrivateXml, tally, metrics);
                Ok(self.effects(count, news_of(owner, announcement)))
            };
            changes.await.map_err(|denial| self.refuse_list(denial))
        })
    }
}

/// What a list changes about the rooms that a transaction showed.
#[derive(Default)]
pub(crate) struct ListPlan {
    items: Vec<StoredPubsubItem>,
    removed: Vec<String>,
    /// The id and the payload of each new or changed item.
    published: Vec<(String, String)>,
    tally: Tally,
}

impl ListPlan {
    fn changes_a_room(&self) -> bool {
        !self.removed.is_empty() || !self.published.is_empty()
    }
}

fn count_list(method: Method, tally: Tally, metrics: &PepMetrics) {
    metrics.legacy_request(method, LegacyOperation::Write, LegacyOutcome::Ok);
    tally.record(method, metrics);
}

/// The list that the clients of one method see: the native rooms, and what else that method stored.
struct View<'a> {
    context: Context<'a>,
    /// Its rooms are never shown, because only the native node holds rooms.
    stored: Option<Box<str>>,
}

impl View<'_> {
    /// Fails when a native room cannot be read. A client that got a shorter list would save it and so remove the
    /// rest. `check` gets the bytes of text of the native rooms after each one, and can stop the work with an error.
    async fn build_in<A: ChunkAllocator, T: PubsubReads>(
        &self,
        transaction: &T,
        check: impl Fn(usize) -> Result<(), Denial>,
        response: &mut Arena<A>,
    ) -> Result<Element, Denial> {
        let items = every_item(&self.context, NATIVE_NODE, transaction).await?;
        let mut native = Vec::with_capacity(items.len());
        let mut pace = Pace::default();
        let mut text = 0;
        for item in &items {
            let room = Room::load(item).await?;
            text += room.text_len();
            native.push(room);
            check(text)?;
            pace.spend(item.payload.len()).await;
        }
        let document = match &self.stored {
            Some(xml) => load_list(xml).await?,
            None => None,
        };
        let stored = document
            .as_ref()
            .map(|document| document.value().resolve(document.arena()))
            .transpose()
            .map_err(Refusal::from)?;
        let rooms = native.iter().map(Room::bookmark);
        legacy_view(rooms, stored.as_ref(), response).map_err(|error| {
            match build_refusal(error, Refusal::ReplyTooComplex) {
                Refusal::ReplyTooComplex => ListFault::TooBig.into(),
                refusal => refusal.into(),
            }
        })
    }
}

impl<S: Storage> Pep<S> {
    fn refuse_list(&self, denial: Denial) -> HandlerError {
        self.metrics.legacy_request(
            Method::PrivateXml,
            LegacyOperation::Write,
            denial.outcome().into(),
        );
        denial.into()
    }

    /// Refuses a list for all that it says alone before it reads a room, because an account can have many large ones.
    ///
    /// What a list does to a room depends on no other room, so those that did not change since the `earlier` plan of the
    /// same list take no more work.
    async fn plan_list<A: ChunkAllocator, T: PubsubReads>(
        &self,
        owner: &AccountKey,
        list: &ElementRef<'_, Arena<A>>,
        earlier: ListPlan,
        transaction: &T,
        mut pace: Pace,
    ) -> Result<ListPlan, Denial> {
        if self.notifier.is_behind(owner) {
            return Err(Denial::Behind);
        }
        let list = read_legacy(list)?;
        let mut ids = list.rooms().iter().map(|room| room.jid);
        if ids.any(|id| id.len() > MAX_PUBSUB_ITEM_ID_BYTES) {
            return Err(ListFault::AddressTooLong.into());
        }
        let context = self.owned(owner)?;
        let limit = item_limit(&context, NATIVE_NODE, transaction).await?;
        if list.rooms().len() > limit {
            return Err(ListFault::TooManyRooms { limit }.into());
        }
        for room in list.rooms() {
            write_room(room, None, context.profile)?;
        }
        let items = every_item(&context, NATIVE_NODE, transaction).await?;
        // Sequence numbers start again when a node is deleted, so only whole items show what is still the same.
        let before: HashMap<_, _> = earlier.items.iter().map(|item| (&*item.id, item)).collect();
        let now: HashMap<_, _> = items.iter().map(|item| (&*item.id, item)).collect();
        let is_same = |id: &str| before.get(id) == now.get(id);
        let mut native = Vec::new();
        for item in items.iter().filter(|item| !is_same(&item.id)) {
            native.push(Room::load(item).await?);
            pace.spend(item.payload.len()).await;
        }
        let rooms: Vec<_> = native.iter().map(Room::bookmark).collect();
        let old: HashMap<_, _> = native.iter().map(|room| (room.id, &room.payload)).collect();
        let earlier = earlier.published.into_iter();
        let mut payloads: HashMap<_, _> = earlier.filter(|(id, _)| is_same(id)).collect();
        for change in legacy_changes(&list, &rooms).changes {
            let room = match change {
                Change::Remove(_) => continue,
                // It only looks new, because an item that is still the same is not read again.
                Change::Add(room) if now.contains_key(room.jid) => continue,
                Change::Add(room) if payloads.contains_key(room.jid) => continue,
                Change::Add(room) | Change::Replace(room) => room,
            };
            let old = old.get(room.jid).copied();
            let payload = encode_room(&room, old, context.profile).await?;
            pace.spend(payload.len()).await;
            payloads.insert(room.jid.into(), payload);
        }
        let listed: HashSet<_> = list.rooms().iter().map(|room| room.jid).collect();
        let ids = items.iter().map(|item| &item.id);
        let removed: Vec<_> = ids.filter(|id| !listed.contains(&***id)).cloned().collect();
        let rooms = list.rooms().iter();
        let published: Vec<_> = rooms
            .filter_map(|room| payloads.remove_entry(room.jid))
            .collect();
        let replaced = items.len() - removed.len() - (list.rooms().len() - published.len());
        let tally = Tally {
            added: published.len() - replaced,
            replaced,
            removed: removed.len(),
            unchanged: list.rooms().len() - published.len(),
        };
        Ok(ListPlan {
            items,
            removed,
            published,
            tally,
        })
    }

    /// Makes the rooms those of `list`, which a client saved. Drop the transaction when this fails.
    async fn replace_rooms<A: ChunkAllocator>(
        &self,
        owner: &AccountKey,
        publisher: &str,
        list: &ElementRef<'_, Arena<A>>,
        plan: ListPlan,
        transaction: &mut S::Write,
    ) -> Result<(Applied, Tally), Denial> {
        let mut plan = self
            .plan_list(owner, list, plan, transaction, Pace::within_a_write())
            .await?;
        let context = self.owned(owner)?;
        let published = plan.published.iter_mut();
        let changes = Edit {
            node: NATIVE_NODE,
            removed: plan.removed.iter().map(String::as_str).collect(),
            published: published
                .map(|(id, payload)| (id.as_str(), take(payload)))
                .collect(),
            publisher,
            published_at: unix_now(),
        };
        let applied = edit(&context, changes, transaction).await?;
        Ok((applied, plan.tally))
    }

    /// The service of the account, for a change that the server makes in the name of its owner.
    fn owned<'a>(&'a self, owner: &'a AccountKey) -> Result<Context<'a>, Refusal> {
        Ok(Context {
            service: owner.as_str(),
            profile: self.profile(owner)?,
            standing: &Standing::Owner,
        })
    }
}

#[derive(Clone, Copy, Default)]
struct Tally {
    added: usize,
    replaced: usize,
    removed: usize,
    unchanged: usize,
}

impl Tally {
    fn record(self, method: Method, metrics: &PepMetrics) {
        for (change, rooms) in [
            (BookmarkChange::Added, self.added),
            (BookmarkChange::Replaced, self.replaced),
            (BookmarkChange::Removed, self.removed),
            (BookmarkChange::Unchanged, self.unchanged),
        ] {
            metrics.bookmark_changes(method, change, rooms);
        }
    }
}

fn write_room(
    room: &Bookmark<'_>,
    old: Option<&NativePayload<'_>>,
    profile: &Profile,
) -> Result<String, Denial> {
    let payload = native_payload(room, old).map_err(|_| Refusal::Internal)?;
    let limit = profile.max_item_bytes.get();
    if payload.len() > limit {
        return Err(ListFault::RoomTooBig { limit }.into());
    }
    Ok(payload)
}

/// Returns the payload to store for a room, which keeps the `<extensions/>` of the old one.
async fn encode_room(
    room: &Bookmark<'_>,
    old: Option<&NativePayload<'_>>,
    profile: &Profile,
) -> Result<String, Denial> {
    let payload = write_room(room, old, profile)?;
    if payload.len() > READABLE_BYTES {
        parse_payload(&payload).await.map_err(|error| match error {
            Unreadable::Corrupt => Refusal::PayloadTooComplex,
            Unreadable::Overloaded => Refusal::Overloaded,
        })?;
    }
    Ok(payload)
}

/// Returns nothing for a document that is no list, because an error would keep the client from its rooms at every read.
async fn load_list(xml: &str) -> Result<Option<Document>, Refusal> {
    let document = match parse_payload(xml).await {
        Ok(document) => document,
        Err(Unreadable::Corrupt) => return Ok(None),
        Err(Unreadable::Overloaded) => return Err(Refusal::Overloaded),
    };
    let root = document.value().resolve(document.arena())?;
    let is_list = is_legacy_list(&root);
    Ok(is_list.then_some(document))
}

/// Returns nothing for data that is not text, which counts like a document that is no list.
async fn stored_list<T: PrivateXmlReads>(
    owner: &AccountKey,
    transaction: &T,
) -> Result<Option<Box<str>>, Refusal> {
    let stored = transaction
        .private_xml(owner, LEGACY_NAMESPACE, LEGACY_ELEMENT)
        .await;
    match stored {
        Ok(stored) => Ok(stored.map(|stored| stored.xml)),
        Err(PrivateXmlError::Storage(error)) if error.kind() == StorageErrorKind::CorruptData => {
            Ok(None)
        }
        Err(PrivateXmlError::Storage(error)) => Err(storage_refusal(&error, "private_xml_read")),
        Err(PrivateXmlError::NoAccount | PrivateXmlError::QuotaExceeded) => Err(Refusal::Internal),
    }
}

#[cfg(test)]
mod tests;
