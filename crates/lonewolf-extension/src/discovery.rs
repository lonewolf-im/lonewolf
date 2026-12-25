// SPDX-License-Identifier: Apache-2.0

use std::sync::{Arc, OnceLock};

use lonewolf_storage::Storage;
use lonewolf_storage::account::AccountKey;
use lonewolf_util::arena::{Arena, ArenaRead, ChunkAllocator, HandleError};
use lonewolf_xmpp::jid::JidRef;
use lonewolf_xmpp::stanza::{BuildError, Element, ElementRef, StanzaErrorCondition, rsm};

use crate::delivery::{HandlerError, HostLookup, SessionLookup};
use crate::{Effects, ExtensionFuture};

pub const INFO_NAMESPACE: &str = "http://jabber.org/protocol/disco#info";
pub const ITEMS_NAMESPACE: &str = "http://jabber.org/protocol/disco#items";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum QueryKind {
    Info,
    Items,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Query<'a> {
    pub kind: QueryKind,
    /// A node name that the response must repeat.
    pub node: Option<&'a str>,
}

impl<'a> Query<'a> {
    /// Parses a discovery query and ignores its children.
    pub fn parse<R: ArenaRead>(payload: ElementRef<'a, R>) -> Result<Option<Self>, HandleError> {
        if payload.name() != "query" {
            return Ok(None);
        }
        let kind = match payload.namespace() {
            INFO_NAMESPACE => QueryKind::Info,
            ITEMS_NAMESPACE => QueryKind::Items,
            _ => return Ok(None),
        };
        Ok(Some(Self {
            kind,
            node: payload.attribute("node", "")?,
        }))
    }
}

/// Builds an info result with identities before features.
pub fn info_in<A: ChunkAllocator>(
    node: Option<&str>,
    identities: &[Identity],
    features: &[&str],
    arena: &mut Arena<A>,
) -> Result<Element, BuildError> {
    let mut children = Vec::with_capacity(identities.len() + features.len());
    for identity in identities {
        let mut builder = Element::builder_in("identity", INFO_NAMESPACE, arena)?
            .attribute("category", "", identity.category)?
            .attribute("type", "", identity.kind)?;
        if let Some(name) = identity.name {
            builder = builder.attribute("name", "", name)?;
        }
        children.push(builder.build()?);
    }
    for feature in features {
        children.push(
            Element::builder_in("feature", INFO_NAMESPACE, arena)?
                .attribute("var", "", feature)?
                .build()?,
        );
    }
    let mut query = Element::builder_in("query", INFO_NAMESPACE, arena)?;
    if let Some(node) = node {
        query = query.attribute("node", "", node)?;
    }
    for child in children {
        query = query.child(child)?;
    }
    query.build()
}

pub fn item_in<A: ChunkAllocator>(
    jid: &str,
    node: Option<&str>,
    name: Option<&str>,
    arena: &mut Arena<A>,
) -> Result<Element, BuildError> {
    let mut item =
        Element::builder_in("item", ITEMS_NAMESPACE, arena)?.attribute("jid", "", jid)?;
    if let Some(node) = node {
        item = item.attribute("node", "", node)?;
    }
    if let Some(name) = name {
        item = item.attribute("name", "", name)?;
    }
    item.build()
}

/// Builds an items result with entries in input order.
pub fn items_in<A: ChunkAllocator>(
    node: Option<&str>,
    items: &[Element],
    arena: &mut Arena<A>,
) -> Result<Element, BuildError> {
    items_with_set_in(node, items, None, arena)
}

/// Builds an items result with entries in input order, then `set`.
pub fn items_with_set_in<A: ChunkAllocator>(
    node: Option<&str>,
    items: &[Element],
    set: Option<Element>,
    arena: &mut Arena<A>,
) -> Result<Element, BuildError> {
    let mut query = Element::builder_in("query", ITEMS_NAMESPACE, arena)?;
    if let Some(node) = node {
        query = query.attribute("node", "", node)?;
    }
    for child in items.iter().copied().chain(set) {
        query = query.child(child)?;
    }
    query.build()
}

/// What a discovery query for one node of an account finds.
pub enum NodeAnswer {
    Found(Element),
    /// The node is missing, or the sender may not read it.
    Unknown,
}

/// Answers discovery queries for the nodes that accounts keep, and deletes these nodes for the operator.
///
/// An error of a query tells the sender that the account exists, so give one only for a failure of the server or about a
/// node that the sender may read.
pub trait AccountNodes<A: ChunkAllocator, S: Storage>: Send + Sync {
    /// Appends one item for each node of `account` that `sender` may read.
    fn list<'a>(
        &'a self,
        account: &'a AccountKey,
        sender: JidRef<'a>,
        transaction: &'a S::Read,
        response: &'a mut Arena<A>,
        items: &'a mut Vec<Element>,
    ) -> ExtensionFuture<'a, Result<(), HandlerError>>;

    /// Answers a query for one node of `account`. Only the items of a node have pages, and `paging` is an error when
    /// the sender asks for one in a malformed way.
    fn node<'a>(
        &'a self,
        account: &'a AccountKey,
        sender: JidRef<'a>,
        query: Query<'a>,
        paging: Result<Option<rsm::Request<'a>>, StanzaErrorCondition>,
        transaction: &'a S::Read,
        response: &'a mut Arena<A>,
    ) -> ExtensionFuture<'a, Result<NodeAnswer, HandlerError>>;

    /// Deletes a node as `account` itself would, but no limit on the changes of the account may refuse it. The effects
    /// follow the commit. `None` when the node does not exist.
    ///
    /// The caller checks in the same transaction that the account exists.
    fn delete_node<'a>(
        &'a self,
        account: &'a AccountKey,
        node: &'a str,
        transaction: &'a mut S::Write,
        hosts: &'a dyn HostLookup,
        sessions: &'a dyn SessionLookup,
    ) -> ExtensionFuture<'a, Result<Option<Effects<A>>, HandlerError>>;
}

/// Empty until an extension of the host registers its provider, which can happen after its users are registered.
pub(crate) type AccountNodesSlot<A, S> = Arc<OnceLock<Arc<dyn AccountNodes<A, S>>>>;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum DiscoScope {
    /// The served domain itself.
    Server,
    /// A local account's bare JID.
    Account,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct Identity {
    pub category: &'static str,
    pub kind: &'static str,
    pub name: Option<&'static str>,
}

/// Each scope's identities and features, and the service domains, are sorted and unique.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Discovery {
    server: Entity,
    account: Entity,
    services: Vec<String>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct Entity {
    identities: Vec<Identity>,
    features: Vec<&'static str>,
}

impl Discovery {
    pub fn identities(&self, scope: DiscoScope) -> &[Identity] {
        &self.entity(scope).identities
    }

    pub fn features(&self, scope: DiscoScope) -> &[&'static str] {
        &self.entity(scope).features
    }

    /// Service domains registered on this host.
    pub fn services(&self) -> &[String] {
        &self.services
    }

    pub(crate) fn add_identity(&mut self, scope: DiscoScope, identity: Identity) {
        let identities = &mut self.entity_mut(scope).identities;
        if let Err(index) = identities.binary_search(&identity) {
            identities.insert(index, identity);
        }
    }

    pub(crate) fn add_feature(&mut self, scope: DiscoScope, feature: &'static str) {
        let features = &mut self.entity_mut(scope).features;
        if let Err(index) = features.binary_search(&feature) {
            features.insert(index, feature);
        }
    }

    pub(crate) fn add_service(&mut self, domain: &str) {
        if let Err(index) = self
            .services
            .binary_search_by(|entry| entry.as_str().cmp(domain))
        {
            self.services.insert(index, domain.into());
        }
    }

    fn entity(&self, scope: DiscoScope) -> &Entity {
        match scope {
            DiscoScope::Server => &self.server,
            DiscoScope::Account => &self.account,
        }
    }

    fn entity_mut(&mut self, scope: DiscoScope) -> &mut Entity {
        match scope {
            DiscoScope::Server => &mut self.server,
            DiscoScope::Account => &mut self.account,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error;

    use lonewolf_util::arena::{ArenaConfig, GlobalChunkAllocator};
    use lonewolf_xmpp::stanza::rsm::{Page, Reply};

    use super::*;

    type TestResult = Result<(), Box<dyn Error>>;

    fn xml(
        element: Element,
        arena: &Arena<GlobalChunkAllocator>,
    ) -> Result<String, Box<dyn Error>> {
        let mut output = String::new();
        element.resolve(arena)?.write_xml(&mut output)?;
        Ok(output)
    }

    #[test]
    fn items_with_set_in_puts_the_set_after_the_items() -> TestResult {
        let mut arena = Arena::<GlobalChunkAllocator>::try_new(ArenaConfig::default())?;
        let items = [
            item_in("a.example", None, None, &mut arena)?,
            item_in("b.example", None, None, &mut arena)?,
        ];
        let set = Reply {
            page: Some(Page {
                first: "a",
                index: Some(0),
                last: "b",
            }),
            count: Some(2),
        }
        .build_in(&mut arena)?;
        let query = items_with_set_in(None, &items, Some(set), &mut arena)?;
        assert_eq!(
            xml(query, &arena)?,
            "<query xmlns=\"http://jabber.org/protocol/disco#items\"><item jid=\"a.example\"/><item jid=\"b.example\"/><set xmlns=\"http://jabber.org/protocol/rsm\"><first index=\"0\">a</first><last>b</last><count>2</count></set></query>"
        );
        Ok(())
    }

    #[test]
    fn a_set_adds_its_written_len_to_an_items_result() -> TestResult {
        for reply in [
            Reply {
                page: Some(Page {
                    first: "a&b<c>d\re",
                    index: Some(1_000_000_000),
                    last: "☃🐺",
                }),
                count: Some(4_000_000_000),
            },
            Reply {
                page: None,
                count: None,
            },
        ] {
            let mut arena = Arena::<GlobalChunkAllocator>::try_new(ArenaConfig::default())?;
            let item = item_in("conference.localhost", None, None, &mut arena)?;
            let set = reply.build_in(&mut arena)?;
            let bare = items_in(None, &[item], &mut arena)?;
            let paged = items_with_set_in(None, &[item], Some(set), &mut arena)?;
            assert_eq!(
                xml(paged, &arena)?.len(),
                xml(bare, &arena)?.len() + reply.written_len(),
                "{reply:?}"
            );
        }
        Ok(())
    }
}
