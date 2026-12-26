// SPDX-License-Identifier: Apache-2.0

//! The node `storage:bookmarks`, where a client keeps its bookmarks as one item with a list (XEP-0048 §3).

use lonewolf_storage::Storage;
use lonewolf_storage::account::AccountKey;
use lonewolf_storage::bookmarks::BookmarkSource;
use lonewolf_util::arena::{Arena, ChunkAllocator};
use lonewolf_xmpp::stanza::ElementRef;

use super::super::metrics::{LegacyOperation, Operation, PepMetrics, RequestOutcome};
use super::super::{Denial, Pace, Pep, news_of, require_account, storage_refusal};
use super::{ListFault, ListPlan, count_list};
use crate::bookmarks::{LEGACY_NAMESPACE, is_legacy_list};
use crate::delivery::{HostLookup, SessionLookup};
use crate::gates::Turn;
use crate::iq::{IqError, IqFuture, IqReply, PlannedSet, PreparedSet};
use crate::pubsub::{
    Action, Envelope, Publication, Publish, Request, close_node, encode_publication,
    publish_encoded,
};

const SOURCE: BookmarkSource = BookmarkSource::LegacyNode;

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
        // A publish that waits holds nothing but its request.
        let turn = self.saves.wait(&owner).await;
        let plan = async {
            if !is_legacy_list(&publish.payload) {
                return Err(ListFault::NotAList.into());
            }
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
                let mut announcements = Vec::new();
                for applied in [&mut item, &mut rooms] {
                    let routing = (hosts, Some(sessions));
                    let announcement = pep
                        .notifier
                        .prepare(&owner, publisher, applied, transaction, routing)
                        .await?;
                    announcements.extend(announcement);
                }
                Ok((item.payload, news_of(&owner, announcements), tally))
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
