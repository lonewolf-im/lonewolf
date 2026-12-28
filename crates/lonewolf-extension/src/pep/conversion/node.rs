// SPDX-License-Identifier: Apache-2.0

//! The node `storage:bookmarks`, where a client keeps its bookmarks as one item with a list (XEP-0048 §3).

use std::mem::take;

use lonewolf_storage::Storage;
use lonewolf_storage::account::AccountKey;
use lonewolf_storage::bookmarks::{BookmarkReads, BookmarkSource};
use lonewolf_storage::pubsub::{PubsubReads, StoredPubsubItem};
use lonewolf_util::arena::{Arena, ArenaConfig, ChunkAllocator, GlobalChunkAllocator};
use lonewolf_xmpp::stanza::{Element, ElementRef};

use super::super::metrics::{
    LegacyOperation, LegacyOutcome, Operation, PepMetrics, RequestOutcome,
};
use super::super::notify::Announcement;
use super::super::requester::pubsub_refusal;
use super::super::{Denial, Pace, Pep, news_of, require_account, storage_refusal};
use super::{ListFault, ListPlan, StoredList, View, count_list};
use crate::bookmarks::{LEGACY_NAMESPACE, NATIVE_NODE, is_legacy_list};
use crate::delivery::{HostLookup, SessionLookup};
use crate::detached::Inherited;
use crate::gates::Turn;
use crate::iq::{IqError, IqFuture, IqReply, PlannedSet, PreparedSet};
use crate::pubsub::{
    Action, Context, Envelope, Items, Profile, Publication, Publish, Refusal, Request, Standing,
    close_node, encode_payload, encode_publication, publish_encoded, retrieve, retrieve_showing,
};

const SOURCE: BookmarkSource = BookmarkSource::LegacyNode;
/// The item that XEP-0048 keeps the list in.
const CURRENT: &str = "current";

/// The publish of a list, planned before the write transaction.
struct ListPublish<'a, A: ChunkAllocator, S> {
    pep: &'a Pep<S>,
    owner: AccountKey,
    publication: Publication<'a>,
    sessions: &'a dyn SessionLookup,
    publish: Publish<'a, Arena<A>>,
    /// The item to store.
    payload: String,
    plan: ListPlan,
    turn: Turn,
}

impl<S: Storage> Pep<S> {
    /// The publish of a list that `payload` asks for, when it asks for one without an error.
    pub(in crate::pep) fn published_list<'a, A: ChunkAllocator>(
        &self,
        owner: &AccountKey,
        payload: ElementRef<'a, Arena<A>>,
    ) -> Option<Publish<'a, Arena<A>>> {
        let envelope = Envelope::read(payload).ok()?;
        if envelope.action() != Action::Publish {
            return None;
        }
        match envelope.request(self.profile(owner).ok()?) {
            Ok(Request::Publish(publish)) if publish.node == LEGACY_NAMESPACE => Some(publish),
            _ => None,
        }
    }

    pub(in crate::pep) async fn prepare_list<'a, A: ChunkAllocator>(
        &'a self,
        owner: AccountKey,
        (publication, sessions): (Publication<'a>, &'a dyn SessionLookup),
        publish: Publish<'a, Arena<A>>,
        storage: &S,
        scratch: &mut Arena<A>,
    ) -> Result<PreparedSet<'a, A, S>, IqError> {
        if !is_legacy_list(&publish.payload) {
            return Err(self.refuse_publish(ListFault::NotAList.into()));
        }
        // A publish that waits holds nothing but its request.
        let turn = self.saves.wait(&owner).await;
        let plan = async {
            let snapshot = storage
                .begin_read()
                .await
                .map_err(|error| storage_refusal(&error, "bookmark_list_begin_read"))?;
            require_account(&owner, &snapshot).await?;
            let context = self.owned(&owner)?;
            let payload = encode_publication(&context, &publish, publication, scratch).await?;
            let earlier = ListPlan::default();
            let plan = self
                .plan_list(
                    &owner,
                    &publish.payload,
                    earlier,
                    &snapshot,
                    Pace::default(),
                )
                .await?;
            Ok((payload, plan))
        };
        let (payload, plan) = plan.await.map_err(|denial| self.refuse_publish(denial))?;
        Ok(PreparedSet::Planned(Box::new(ListPublish {
            pep: self,
            owner,
            publication,
            sessions,
            publish,
            payload,
            plan,
            turn,
        })))
    }

    /// Answers the owner who asks for items of the node. The newest item shows all bookmarks, and the client finds it
    /// even when it was never published.
    pub(in crate::pep) async fn retrieve_list<A: ChunkAllocator>(
        &self,
        owner: &AccountKey,
        request: &Items<'_>,
        transaction: &S::Read,
        response: &mut Arena<A>,
    ) -> Result<Element, Denial> {
        let context = self.owned(owner)?;
        let is_asked = |id: &str| request.ids.is_empty() || request.ids.contains(&id);
        let newest = ListItem::find(owner, transaction).await?;
        let Some(ListItem { item, stored }) =
            newest.filter(|newest| newest.stored.is_some() || is_asked(CURRENT))
        else {
            return Ok(retrieve(&context, request, transaction, response).await?);
        };
        let mut is_shown = false;
        let show = async |response: &mut Arena<A>| {
            is_shown = true;
            let view = View {
                owner,
                context,
                source: SOURCE,
                stored,
            };
            view.build_in(transaction, |_| Ok(()), response).await
        };
        let reply = retrieve_showing(&context, request, &item, show, transaction, response).await;
        if is_shown {
            let outcome = reply
                .as_ref()
                .map_or_else(|denial| denial.outcome().into(), |_| LegacyOutcome::Ok);
            self.metrics
                .legacy_request(SOURCE, LegacyOperation::Read, outcome);
        }
        reply
    }

    fn refuse_publish(&self, denial: Denial) -> IqError {
        let outcome = denial.outcome();
        self.metrics.request(Operation::Publish, outcome);
        self.metrics
            .legacy_request(SOURCE, LegacyOperation::Write, outcome.into());
        denial.into()
    }
}

impl<A: ChunkAllocator, S: Storage> PlannedSet<A, S> for ListPublish<'_, A, S> {
    fn apply<'a>(
        self: Box<Self>,
        transaction: &'a mut S::Write,
        hosts: &'a dyn HostLookup,
        response: &'a mut Arena<A>,
    ) -> IqFuture<'a, A>
    where
        Self: 'a,
    {
        Box::pin(async move {
            let Self {
                pep,
                owner,
                publication,
                sessions,
                publish,
                payload,
                plan,
                turn,
            } = *self;
            let publisher = publication.publisher;
            let result = async {
                require_account(&owner, transaction).await?;
                let list = &publish.payload;
                let (mut rooms, tally) = pep
                    .replace_rooms((&owner, publisher), SOURCE, list, plan, transaction)
                    .await?;
                let context = pep.owned(&owner)?;
                close_node(&context, LEGACY_NAMESPACE, transaction).await?;
                let mut item = publish_encoded(
                    &context,
                    &publish,
                    publication,
                    payload,
                    transaction,
                    response,
                )
                .await?;
                let notifier = &pep.notifier;
                let routing = (hosts, Some(sessions));
                let list = notifier
                    .prepare(&owner, publisher, &mut item, transaction, routing)
                    .await?;
                let rooms = notifier
                    .prepare(&owner, publisher, &mut rooms, transaction, routing)
                    .await?;
                let rooms = rooms.map(Announcement::without_list);
                let news = news_of(&owner, list.into_iter().chain(rooms));
                Ok((item.payload, news, tally))
            };
            let (reply, news, tally) = result.await.map_err(|denial| pep.refuse_publish(denial))?;
            let count = move |metrics: &PepMetrics| {
                metrics.request(Operation::Publish, RequestOutcome::Ok);
                count_list(SOURCE, tally, metrics);
                // The effects follow the commit, so the next save of the account finds this one stored.
                drop(turn);
            };
            Ok(IqReply::new(reply, pep.effects(count, news)))
        })
    }
}

/// The item that shows all bookmarks of an account.
pub(in crate::pep) struct ListItem {
    /// Without its payload. The newest item of the node, or a made-up one when the account published no list.
    pub(in crate::pep) item: StoredPubsubItem,
    stored: Option<StoredList>,
}

/// The item of an account without bookmarks.
impl Default for ListItem {
    fn default() -> Self {
        Self {
            item: StoredPubsubItem {
                // Storage gives this number to no item.
                sequence: 0,
                id: CURRENT.into(),
                publisher: String::new(),
                published_at: 0,
                payload: String::new(),
            },
            stored: None,
        }
    }
}

impl ListItem {
    /// Returns nothing when neither node holds an item. The item names who published last to either node.
    pub(in crate::pep) async fn find<T: PubsubReads>(
        owner: &AccountKey,
        transaction: &T,
    ) -> Result<Option<Self>, Refusal> {
        let mut found = last_item(owner, LEGACY_NAMESPACE, transaction)
            .await?
            .map(|mut item| Self {
                stored: Some(Ok(take(&mut item.payload).into())),
                item,
            });
        if let Some(room) = last_item(owner, NATIVE_NODE, transaction).await? {
            let list = found.get_or_insert_default();
            if room.published_at >= list.item.published_at {
                list.item.publisher = room.publisher;
                list.item.published_at = room.published_at;
            }
        }
        Ok(found)
    }

    /// Fills in the payload that a client could publish as this list, and refuses one that the service would not take.
    pub(in crate::pep) async fn build<T: BookmarkReads + PubsubReads>(
        self,
        owner: &AccountKey,
        profile: &Profile,
        is_deleted: impl Fn() -> bool,
        transaction: &T,
    ) -> Result<StoredPubsubItem, Denial> {
        let view = View {
            owner,
            context: Context {
                service: owner.as_str(),
                profile,
                standing: &Standing::Owner,
            },
            source: SOURCE,
            stored: self.stored,
        };
        let check = |text| {
            if is_deleted() {
                Err(Denial::Hidden)
            } else if text > profile.max_item_bytes.get() {
                Err(ListFault::TooBig.into())
            } else {
                Ok(())
            }
        };
        let mut arena = scratch()?;
        let list = view.build_in(transaction, check, &mut arena).await?;
        let list = list.resolve(&arena).map_err(Refusal::from)?;
        let payload = encode_payload(&list, Inherited::default(), profile, &mut scratch()?).await?;
        Ok(StoredPubsubItem {
            payload,
            ..self.item
        })
    }
}

fn scratch() -> Result<Arena<GlobalChunkAllocator>, Refusal> {
    Arena::try_new(ArenaConfig::default()).map_err(|_| Refusal::Overloaded)
}

pub(super) async fn last_item<T: PubsubReads>(
    owner: &AccountKey,
    node: &str,
    transaction: &T,
) -> Result<Option<StoredPubsubItem>, Refusal> {
    transaction
        .pubsub_last_item(owner.as_str(), node)
        .await
        .map_err(|error| pubsub_refusal(&error))
}
