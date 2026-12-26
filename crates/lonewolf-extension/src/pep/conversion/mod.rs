// SPDX-License-Identifier: Apache-2.0

//! Keeps the bookmark list in the private XML of an account and its native bookmarks the same (XEP-0402 §5.3). The
//! native node is the only store of rooms, and the list is a view of it.
//!
//! Never log a list, a room or what a room holds, because bookmarks can name private rooms and hold their passwords.

use std::collections::HashMap;

use lonewolf_storage::account::AccountKey;
use lonewolf_storage::bookmarks::{BookmarkError, BookmarkReads, BookmarkSource, BookmarkWrites};
use lonewolf_storage::private::{PrivateXmlError, PrivateXmlReads};
use lonewolf_storage::pubsub::{MAX_PUBSUB_ITEM_ID_BYTES, PubsubReads, StoredPubsubItem};
use lonewolf_storage::{Storage, StorageErrorKind};
use lonewolf_util::arena::{Arena, ChunkAllocator, GlobalChunkAllocator};
use lonewolf_xmpp::parser::Parsed;
use lonewolf_xmpp::stanza::{
    Element, ElementRef, StanzaErrorCondition, StanzaErrorText, XML_NAMESPACE,
};

use super::metrics::{
    BookmarkChange, ChangeSource, LegacyOperation, LegacyOutcome, Method, PepMetrics,
};
use super::{Denial, News, Pep, RequestOutcome, storage_refusal, unix_now};
use crate::bookmarks::{
    Bookmark, Change, LEGACY_ELEMENT, LEGACY_NAMESPACE, LegacyWrite, ListError, ListMode,
    NATIVE_NODE, PrivateBookmarks, import_rooms, is_legacy_list, legacy_changes, legacy_view,
    native_payload, read_legacy, read_native,
};
use crate::delivery::{HandlerError, HostLookup};
use crate::detached::{Inherited, Unreadable};
use crate::iq::{IqRequest, XmlSpace};
use crate::pubsub::{
    Context, Edit, Edited, Profile, Refusal, Standing, build_refusal, edit, encode_payload,
    every_item, item_limit, parse_payload, stored_payload, unreadable,
};
use crate::{Effects, ExtensionFuture};

type Document = Parsed<Element, GlobalChunkAllocator>;
/// The text of a stored list, unless it is not even text.
type StoredList = Result<Box<str>, Unreadable>;

const LIST_DECODE: &str = "private_xml_decode";

/// Why a bookmark list is not read or replaced.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ListRefusal {
    MissingAddress,
    TooManyRooms {
        limit: usize,
    },
    AddressTooLong,
    RoomTooBig {
        limit: usize,
    },
    /// The whole list does not fit the memory of one reply.
    ListTooBig,
    Denied(Denial),
}

impl From<Denial> for ListRefusal {
    fn from(denial: Denial) -> Self {
        Self::Denied(denial)
    }
}

impl From<Refusal> for ListRefusal {
    fn from(refusal: Refusal) -> Self {
        Self::Denied(refusal.into())
    }
}

impl From<ListError> for ListRefusal {
    fn from(error: ListError) -> Self {
        match error {
            ListError::MissingAddress => Self::MissingAddress,
            ListError::NotALegacyList | ListError::Access(_) => Refusal::Internal.into(),
        }
    }
}

impl From<ListRefusal> for HandlerError {
    fn from(refusal: ListRefusal) -> Self {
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
        match refusal {
            ListRefusal::MissingAddress => Self::described(
                StanzaErrorCondition::BadRequest,
                StanzaErrorText::Static("Give each bookmarked room an address."),
            ),
            ListRefusal::TooManyRooms { limit: max } => limit(
                "The bookmark list is limited to ",
                max,
                " rooms. Remove rooms before adding another one.",
            ),
            ListRefusal::AddressTooLong => limit(
                "The address of a bookmarked room is limited to ",
                MAX_PUBSUB_ITEM_ID_BYTES,
                " bytes.",
            ),
            ListRefusal::RoomTooBig { limit: max } => limit(
                "A bookmark exceeds the ",
                max,
                "-byte limit. Use a shorter name, nickname or password.",
            ),
            ListRefusal::ListTooBig => Self::described(
                StanzaErrorCondition::ResourceConstraint,
                StanzaErrorText::Static(
                    "The bookmark list is too large for one reply. Remove bookmarks first.",
                ),
            ),
            ListRefusal::Denied(denial) => denial.into(),
        }
    }
}

impl ListRefusal {
    fn outcome(self) -> LegacyOutcome {
        match self {
            Self::MissingAddress => LegacyOutcome::Invalid,
            Self::TooManyRooms { .. }
            | Self::AddressTooLong
            | Self::RoomTooBig { .. }
            | Self::ListTooBig => LegacyOutcome::Limit,
            Self::Denied(denial) => match denial.outcome() {
                RequestOutcome::Invalid => LegacyOutcome::Invalid,
                RequestOutcome::Limit => LegacyOutcome::Limit,
                RequestOutcome::Ok
                | RequestOutcome::Refused
                | RequestOutcome::Hidden
                | RequestOutcome::Failed => LegacyOutcome::Failed,
            },
        }
    }
}

/// A native item with the fields that a list shows, without the memory of its parsed payload.
struct Room {
    item: StoredPubsubItem,
    name: Option<Box<str>>,
    autojoin: bool,
    nick: Option<Box<str>>,
    password: Option<Box<str>>,
}

impl Room {
    async fn load(item: StoredPubsubItem) -> Result<Self, Refusal> {
        let payload = stored_payload(&item).await?;
        let Bookmark {
            name,
            autojoin,
            nick,
            password,
            ..
        } = read_native(&item.id, &payload.value().resolve(payload.arena())?)?;
        let [name, nick, password] = [name, nick, password].map(|field| field.map(Box::from));
        Ok(Self {
            item,
            name,
            autojoin,
            nick,
            password,
        })
    }

    fn bookmark(&self) -> Bookmark<'_> {
        Bookmark {
            jid: &self.item.id,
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
            let list = self.view(owner, transaction, response).await;
            let outcome = list
                .as_ref()
                .map_or_else(|refusal| refusal.outcome(), |_| LegacyOutcome::Ok);
            self.metrics
                .legacy_request(Method::PrivateXml, LegacyOperation::Read, outcome);
            list.map_err(HandlerError::from)
        })
    }

    fn replace<'a>(
        &'a self,
        owner: &'a AccountKey,
        request: &'a IqRequest<'a, A>,
        list: &'a ElementRef<'a, Arena<A>>,
        transaction: &'a mut S::Write,
        hosts: &'a dyn HostLookup,
    ) -> ExtensionFuture<'a, Result<Effects<A>, HandlerError>> {
        Box::pin(async move {
            self.replace_rooms(owner, request, list, transaction, hosts)
                .await
                .map_err(|refusal| {
                    self.metrics.legacy_request(
                        Method::PrivateXml,
                        LegacyOperation::Write,
                        refusal.outcome(),
                    );
                    refusal.into()
                })
        })
    }
}

impl<S: Storage> Pep<S> {
    async fn view<A: ChunkAllocator>(
        &self,
        owner: &AccountKey,
        transaction: &S::Read,
        response: &mut Arena<A>,
    ) -> Result<Element, ListRefusal> {
        let native = native_rooms(&self.owned(owner)?, transaction).await?;
        let document = match stored_list(owner, transaction).await? {
            Some(xml) => match load_list(&xml).await {
                Ok(document) => Some(document),
                // The import left out this list, so the native rooms are all that there are.
                Err(Unreadable::Corrupt) if is_imported(owner, transaction).await? => None,
                Err(error) => return Err(unreadable(error, LIST_DECODE).into()),
            },
            None => None,
        };
        let stored = document
            .as_ref()
            .map(|document| document.value().resolve(document.arena()))
            .transpose()
            .map_err(Refusal::from)?;
        let mut rooms: Vec<_> = native.iter().map(Room::bookmark).collect();
        if let Some(stored) = &stored
            && !is_imported(owner, transaction).await?
        {
            let list = read_legacy(stored, ListMode::Lenient)?;
            rooms.extend(import_rooms(&list, native.iter().map(|room| &*room.item.id)).rooms);
        }
        legacy_view(rooms, stored.as_ref(), response).map_err(|error| {
            match build_refusal(error, Refusal::ReplyTooComplex) {
                Refusal::ReplyTooComplex => ListRefusal::ListTooBig,
                refusal => refusal.into(),
            }
        })
    }

    async fn replace_rooms<A: ChunkAllocator>(
        &self,
        owner: &AccountKey,
        request: &IqRequest<'_, A>,
        list: &ElementRef<'_, Arena<A>>,
        transaction: &mut S::Write,
        hosts: &dyn HostLookup,
    ) -> Result<Effects<A>, ListRefusal> {
        let list = read_legacy(list, ListMode::Strict)?;
        let context = self.owned(owner)?;
        let limit = item_limit(&context, NATIVE_NODE, transaction).await?;
        if list.rooms().len() > limit {
            return Err(ListRefusal::TooManyRooms { limit });
        }
        if !list.rooms().iter().all(has_valid_id) {
            return Err(ListRefusal::AddressTooLong);
        }
        let native = native_rooms(&context, transaction).await?;
        let rooms: Vec<_> = native.iter().map(Room::bookmark).collect();
        let LegacyWrite { changes, unchanged } = legacy_changes(&list, &rooms);
        if !changes.is_empty() && self.notifier.is_behind(owner) {
            return Err(Denial::Behind.into());
        }
        let items: HashMap<_, _> = native
            .iter()
            .map(|room| (&*room.item.id, &room.item))
            .collect();
        let mut tally = Tally {
            unchanged,
            ..Tally::default()
        };
        let mut removed = Vec::new();
        let mut published = Vec::new();
        for change in &changes {
            let (room, old) = match change {
                Change::Add(room) => (room, None),
                Change::Replace(room) => (room, items.get(room.jid).copied()),
                Change::Remove(id) => {
                    removed.push(*id);
                    continue;
                }
            };
            let payload = encode_room(room, old, context.profile)
                .await
                .map_err(|refusal| match refusal {
                    Refusal::PayloadTooBig { limit } => ListRefusal::RoomTooBig { limit },
                    refusal => refusal.into(),
                })?;
            match old {
                None => tally.added += 1,
                Some(_) => tally.replaced += 1,
            }
            published.push((room.jid, payload));
        }
        tally.removed = removed.len();
        let changes = Edit {
            node: NATIVE_NODE,
            removed,
            published,
            publisher: request.sender.as_str(),
            published_at: unix_now(),
        };
        let Edited {
            mut applied,
            stopped_by,
        } = edit(&context, changes, transaction).await?;
        if let Some(refusal) = stopped_by {
            return Err(refusal.into());
        }
        if !is_imported(owner, transaction).await? {
            mark_imported(owner, transaction).await?;
        }
        let announcement = self
            .notifier
            .prepare(
                owner,
                request.sender.as_str(),
                &mut applied,
                transaction,
                (hosts, request.sessions),
            )
            .await?;
        let news = announcement.map(|news| (owner.clone(), News::Change(news)));
        Ok(self.effects(
            move |metrics| {
                metrics.legacy_request(
                    Method::PrivateXml,
                    LegacyOperation::Write,
                    LegacyOutcome::Ok,
                );
                tally.record(ChangeSource::PrivateXml, metrics);
            },
            news,
        ))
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

/// What happened to the rooms of one list.
#[derive(Clone, Copy, Default)]
struct Tally {
    added: usize,
    replaced: usize,
    removed: usize,
    unchanged: usize,
    skipped: usize,
}

impl Tally {
    fn record(self, source: ChangeSource, metrics: &PepMetrics) {
        for (change, rooms) in [
            (BookmarkChange::Added, self.added),
            (BookmarkChange::Replaced, self.replaced),
            (BookmarkChange::Removed, self.removed),
            (BookmarkChange::Unchanged, self.unchanged),
            (BookmarkChange::Skipped, self.skipped),
        ] {
            metrics.bookmark_changes(source, change, rooms);
        }
    }
}

fn has_valid_id(room: &Bookmark<'_>) -> bool {
    room.jid.len() <= MAX_PUBSUB_ITEM_ID_BYTES
}

/// The rooms of the native node, oldest first.
async fn native_rooms<T: PubsubReads>(
    context: &Context<'_>,
    transaction: &T,
) -> Result<Vec<Room>, Refusal> {
    let items = every_item(context, NATIVE_NODE, transaction).await?;
    let mut rooms = Vec::with_capacity(items.len());
    for item in items {
        rooms.push(Room::load(item).await?);
    }
    Ok(rooms)
}

/// Returns the payload to store for a room, which keeps the `<extensions/>` of the old one in its language and space.
async fn encode_room(
    room: &Bookmark<'_>,
    old: Option<&StoredPubsubItem>,
    profile: &Profile,
) -> Result<String, Refusal> {
    let old = match old {
        Some(item) => Some(stored_payload(item).await?),
        None => None,
    };
    let old = old
        .as_ref()
        .map(|old| old.value().resolve(old.arena()))
        .transpose()?;
    let inherited = match &old {
        Some(old) => Inherited {
            lang: old.attribute("lang", XML_NAMESPACE)?,
            space: old
                .attribute("space", XML_NAMESPACE)?
                .map(XmlSpace::from_attribute),
        },
        None => Inherited::default(),
    };
    let arena = || Arena::try_new(Default::default()).map_err(|_| Refusal::Overloaded);
    let (mut arena, mut scratch) = (arena()?, arena()?);
    let payload = native_payload(room, old.as_ref(), &mut arena)
        .map_err(|error| build_refusal(error, Refusal::PayloadTooComplex))?;
    encode_payload(&payload.resolve(&arena)?, inherited, profile, &mut scratch).await
}

/// Loads a stored list, or fails when no client can have meant it as one.
async fn load_list(xml: &StoredList) -> Result<Document, Unreadable> {
    let document = parse_payload(xml.as_deref().map_err(|error| *error)?).await?;
    let is_list = document
        .value()
        .resolve(document.arena())
        .is_ok_and(|root| is_legacy_list(&root));
    is_list.then_some(document).ok_or(Unreadable::Corrupt)
}

async fn stored_list<T: PrivateXmlReads>(
    owner: &AccountKey,
    transaction: &T,
) -> Result<Option<StoredList>, Refusal> {
    let stored = transaction
        .private_xml(owner, LEGACY_NAMESPACE, LEGACY_ELEMENT)
        .await;
    match stored {
        Ok(stored) => Ok(stored.map(|stored| Ok(stored.xml))),
        Err(PrivateXmlError::Storage(error)) if error.kind() == StorageErrorKind::CorruptData => {
            Ok(Some(Err(Unreadable::Corrupt)))
        }
        Err(PrivateXmlError::Storage(error)) => Err(storage_refusal(&error, "private_xml_read")),
        Err(PrivateXmlError::NoAccount | PrivateXmlError::QuotaExceeded) => Err(Refusal::Internal),
    }
}

async fn is_imported<T: BookmarkReads>(
    owner: &AccountKey,
    transaction: &T,
) -> Result<bool, Refusal> {
    transaction
        .bookmarks_imported(owner, BookmarkSource::PrivateXml)
        .await
        .map_err(|BookmarkError::Storage(error)| storage_refusal(&error, "bookmark_mark_read"))
}

async fn mark_imported<T: BookmarkWrites>(
    owner: &AccountKey,
    transaction: &mut T,
) -> Result<(), Refusal> {
    transaction
        .mark_bookmarks_imported(owner, BookmarkSource::PrivateXml)
        .await
        .map_err(|BookmarkError::Storage(error)| storage_refusal(&error, "bookmark_mark_write"))
}

#[cfg(test)]
mod tests;
