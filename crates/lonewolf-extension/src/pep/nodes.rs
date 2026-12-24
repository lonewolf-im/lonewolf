// SPDX-License-Identifier: Apache-2.0

//! Shows the nodes of an account in service discovery, to those who may read them.

use std::num::NonZeroUsize;

use lonewolf_storage::Storage;
use lonewolf_storage::account::AccountKey;
use lonewolf_storage::pubsub::PubsubReads;
use lonewolf_util::arena::{Arena, ChunkAllocator};
use lonewolf_xmpp::jid::JidRef;
use lonewolf_xmpp::stanza::{Element, StanzaErrorCondition, escaped_len, rsm};

use super::Pep;
use super::requester::{Relation, groups_for, groups_of, pubsub_refusal, relate};
use crate::ExtensionFuture;
use crate::delivery::HandlerError;
use crate::discovery::{AccountNodes, NodeAnswer, Query, QueryKind, item_in};
use crate::pubsub::{
    Access, AccessModel, Context, NodeConfig, Refusal, discover_items, discover_node, read_access,
};

/// The most bytes that the entries of one list take when they are written, because another server can refuse a long
/// stanza.
const MAX_LIST_BYTES: usize = 131_072;
const ENTRY_MARKUP: usize = "<item jid=\"\" node=\"\"/>".len();
/// The most bytes of nodes that one list reads before its last read. The asker may see none of them.
const MAX_READ_BYTES: usize = 262_144;
const NODES_PER_READ: NonZeroUsize = NonZeroUsize::new(16).unwrap();

impl<A: ChunkAllocator, S: Storage> AccountNodes<A, S> for Pep<S> {
    fn list<'a>(
        &'a self,
        account: &'a AccountKey,
        sender: JidRef<'a>,
        transaction: &'a S::Read,
        response: &'a mut Arena<A>,
        items: &'a mut Vec<Element>,
    ) -> ExtensionFuture<'a, Result<(), HandlerError>> {
        Box::pin(async move {
            let service = account.as_str();
            let relation = relate(account, sender, transaction).await?;
            let mut groups = None;
            let mut after = None;
            let mut room = MAX_LIST_BYTES;
            let mut read = 0;
            while read <= MAX_READ_BYTES {
                let nodes = transaction
                    .pubsub_nodes_after(service, after.as_deref(), NODES_PER_READ)
                    .await
                    .map_err(|error| pubsub_refusal(&error))?;
                if nodes.is_empty() {
                    return Ok(());
                }
                for stored in nodes {
                    read += service.len() + stored.node.len() + stored.record.len();
                    let config = NodeConfig::decode(&stored.record);
                    let is_by_group = config
                        .as_ref()
                        .is_some_and(|config| config.access == AccessModel::Roster);
                    if relation == Relation::Contact && is_by_group && groups.is_none() {
                        groups = Some(groups_of(account, sender, transaction).await?);
                    }
                    let groups: Vec<_> = groups.iter().flatten().map(|group| &**group).collect();
                    let is_readable = relation == Relation::Owner
                        || config.is_some_and(|config| {
                            read_access(&config, &relation.standing(&groups)) == Access::Granted
                        });
                    if is_readable {
                        let written = ENTRY_MARKUP
                            + escaped_len(service, true)
                            + escaped_len(&stored.node, true);
                        let Some(rest) = room.checked_sub(written) else {
                            return Ok(());
                        };
                        room = rest;
                        items.push(
                            item_in(service, Some(&stored.node), None, response)
                                .map_err(|_| StanzaErrorCondition::ResourceConstraint)?,
                        );
                    }
                    after = Some(stored.node);
                }
            }
            Ok(())
        })
    }

    fn node<'a>(
        &'a self,
        account: &'a AccountKey,
        sender: JidRef<'a>,
        query: Query<'a>,
        paging: Result<Option<rsm::Request<'a>>, StanzaErrorCondition>,
        transaction: &'a S::Read,
        response: &'a mut Arena<A>,
    ) -> ExtensionFuture<'a, Result<NodeAnswer, HandlerError>> {
        Box::pin(async move {
            let Some(node) = query.node else {
                return Ok(NodeAnswer::Unknown);
            };
            let relation = relate(account, sender, transaction).await?;
            let Some(groups) = groups_for(account, sender, relation, node, transaction).await?
            else {
                return Ok(NodeAnswer::Unknown);
            };
            let groups: Vec<_> = groups.iter().map(|group| &**group).collect();
            let context = Context {
                service: account.as_str(),
                profile: self.profile(account)?,
                standing: &relation.standing(&groups),
            };
            let found = match query.kind {
                QueryKind::Info => discover_node(&context, node, transaction, response).await,
                QueryKind::Items => {
                    discover_items(&context, node, paging?, transaction, response).await
                }
            };
            match found {
                Ok(payload) => Ok(NodeAnswer::Found(payload)),
                Err(
                    Refusal::NodeMissing
                    | Refusal::PresenceRequired
                    | Refusal::NotInRosterGroup
                    | Refusal::ClosedNode,
                ) => Ok(NodeAnswer::Unknown),
                Err(refusal) => Err(refusal.into()),
            }
        })
    }
}
