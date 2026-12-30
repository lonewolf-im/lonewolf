// SPDX-License-Identifier: Apache-2.0

//! Shares the avatar of an account with the clients of its vCard (XEP-0398).

use std::num::NonZeroUsize;

use lonewolf_storage::Storage;
use lonewolf_storage::account::AccountKey;
use lonewolf_storage::pubsub::{PubsubReads, PubsubWrites};
use lonewolf_util::arena::ChunkAllocator;
use lonewolf_xmpp::jid::JidRef;
use lonewolf_xmpp::stanza::{NodeRef, StanzaErrorCondition, StanzaErrorText};

use super::requester::{Groups, Relation, groups_of, pubsub_refusal, relate};
use super::{Denial, Pep, news_of, unix_now};
use crate::avatar::{Avatars, Picture};
use crate::delivery::{HandlerError, HostLookup};
use crate::detached::Unreadable;
use crate::iq::IqRequest;
use crate::presence::PresenceScope;
use crate::pubsub::{
    Access, AccessModel, Applied, ConfigChange, Create, Edit, NodeConfig, Refusal, Standing,
    create, edit, parse_payload, purge, random_id, read_access,
};
use crate::{Effects, ExtensionFuture};

const DATA_NODE: &str = "urn:xmpp:avatar:data";
const METADATA_NODE: &str = "urn:xmpp:avatar:metadata";
/// The payload that says that there is no avatar.
const NO_METADATA: &str =
    r#"<metadata xmlns="urn:xmpp:avatar:metadata" xml:lang="" xml:space="default"/>"#;
/// The most metadata that is parsed. Avatars need far less, and parsing markup is slow.
const MAX_METADATA_BYTES: usize = 4_096;
/// The most ids that are read to find a stored picture, in bytes. This is enough for about 1,000 pictures.
const MAX_ID_BYTES: NonZeroUsize = NonZeroUsize::new(131_072).unwrap();

impl<A: ChunkAllocator, S: Storage> Avatars<A, S> for Pep<S> {
    fn serves(&self, host: &str) -> bool {
        self.profiles.contains_key(host)
    }

    fn show<'a>(
        &'a self,
        owner: &'a AccountKey,
        reader: JidRef<'a>,
        transaction: &'a S::Read,
    ) -> ExtensionFuture<'a, Result<Option<Picture>, HandlerError>> {
        Box::pin(async move {
            let relation = relate(owner, reader, transaction).await?;
            // Read whatever the nodes admit, so that the time does not tell who they are for.
            let groups = if relation == Relation::Contact {
                groups_of(owner, reader, transaction).await?
            } else {
                Groups::new()
            };
            let groups: Vec<_> = groups.iter().map(|group| &**group).collect();
            // Looks at both nodes before any item, so that the time does not tell of a hidden picture.
            if !self
                .is_shown_to(owner, &relation.standing(&groups), transaction)
                .await?
            {
                return Ok(None);
            }
            let Some(id) = current(owner, transaction).await? else {
                return Ok(None);
            };
            Ok(stored_picture(owner, &id, transaction).await?)
        })
    }

    fn hash<'a>(
        &'a self,
        owner: &'a AccountKey,
        scope: PresenceScope,
        transaction: &'a S::Read,
    ) -> ExtensionFuture<'a, Result<Option<String>, HandlerError>> {
        Box::pin(async move {
            let mut id = current(owner, transaction).await?.unwrap_or_default();
            let (standing, hidden) = match scope {
                // Without a group, so that only what every contact may see counts. An empty hash would make some
                // clients remove the picture for the contacts who may see it.
                PresenceScope::Broadcast => (Standing::Contact { groups: &[] }, None),
                PresenceScope::Directed => (Standing::Other, Some(String::new())),
            };
            if !id.is_empty() && !self.is_shown_to(owner, &standing, transaction).await? {
                return Ok(hidden);
            }
            id.make_ascii_lowercase();
            Ok(Some(id))
        })
    }

    fn replace<'a>(
        &'a self,
        owner: &'a AccountKey,
        request: &'a IqRequest<'a, A>,
        picture: Option<Picture>,
        transaction: &'a mut S::Write,
        hosts: &'a dyn HostLookup,
    ) -> ExtensionFuture<'a, Result<Effects<A>, HandlerError>> {
        Box::pin(async move {
            let is_same = match (&picture, current(owner, transaction).await?) {
                (None, None) => true,
                (Some(picture), Some(id)) if picture.id.eq_ignore_ascii_case(&id) => {
                    stored_picture(owner, &id, transaction).await?.is_some()
                }
                _ => false,
            };
            if is_same {
                return Ok(Effects::none());
            }
            if self.notifier.is_behind(owner) {
                return Err(Denial::Behind.into());
            }
            let requester = request.sender.as_str();
            let changes = match picture {
                Some(picture) => {
                    self.publish_picture(owner, requester, &picture, transaction)
                        .await?
                }
                None => self.remove_picture(owner, requester, transaction).await?,
            };
            let mut announcements = Vec::with_capacity(changes.len());
            for mut applied in changes {
                let routing = (hosts, request.sessions);
                let announcement = self
                    .notifier
                    .prepare(owner, requester, &mut applied, transaction, routing)
                    .await?;
                announcements.extend(announcement);
            }
            Ok(self.effects(|_| {}, news_of(owner, announcements)))
        })
    }
}

impl<S: Storage> Pep<S> {
    /// Whether this standing lets somebody read both nodes of the avatar.
    async fn is_shown_to<T: PubsubReads>(
        &self,
        owner: &AccountKey,
        standing: &Standing<'_>,
        transaction: &T,
    ) -> Result<bool, Refusal> {
        for node in [DATA_NODE, METADATA_NODE] {
            let config = self.config(owner, node, transaction).await?;
            if config.is_none_or(|config| read_access(&config, standing) != Access::Granted) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    async fn config<T: PubsubReads>(
        &self,
        owner: &AccountKey,
        node: &str,
        transaction: &T,
    ) -> Result<Option<NodeConfig>, Refusal> {
        let stored = transaction
            .pubsub_node(owner.as_str(), node)
            .await
            .map_err(|error| pubsub_refusal(&error))?;
        let profile = self.profile(owner)?;
        Ok(stored.and_then(|stored| profile.stored_config(&stored)))
    }

    async fn publish_picture<T: PubsubReads + PubsubWrites>(
        &self,
        owner: &AccountKey,
        publisher: &str,
        picture: &Picture,
        transaction: &mut T,
    ) -> Result<Vec<Applied>, HandlerError> {
        let context = self.owned(owner)?;
        let data = picture.data();
        let limit = context.profile.item_bytes(DATA_NODE);
        if data.len() > limit {
            return Err(HandlerError::described(
                StanzaErrorCondition::ResourceConstraint,
                StanzaErrorText::Limit {
                    prefix: "The photo of the vCard exceeds the ",
                    max: limit,
                    suffix: "-byte limit, which counts Base64 data. Use a smaller picture.",
                },
            ));
        }
        for (node, other) in [(DATA_NODE, METADATA_NODE), (METADATA_NODE, DATA_NODE)] {
            if self.config(owner, node, transaction).await?.is_some() {
                continue;
            }
            // The photo of a vCard is public. But when the other node is there, only its readers may learn of the avatar.
            let change = match self.config(owner, other, transaction).await? {
                Some(other) => ConfigChange::readers(other.access, other.roster_groups),
                None => ConfigChange::readers(AccessModel::Open, Vec::new()),
            };
            create(&context, &Create { node, change }, transaction).await?;
        }
        let data = publication(DATA_NODE, (&picture.id, data), publisher);
        let metadata = publication(METADATA_NODE, (&picture.id, picture.metadata()), publisher);
        Ok(vec![
            edit(&context, data, transaction).await?,
            edit(&context, metadata, transaction).await?,
        ])
    }

    /// Removes the data too, because whoever knows its id could still read it.
    async fn remove_picture<T: PubsubReads + PubsubWrites>(
        &self,
        owner: &AccountKey,
        publisher: &str,
        transaction: &mut T,
    ) -> Result<Vec<Applied>, Refusal> {
        let context = self.owned(owner)?;
        let mut changes = Vec::with_capacity(2);
        match purge(&context, DATA_NODE, transaction).await {
            Err(Refusal::NodeMissing) => {}
            purged => changes.push(purged?),
        }
        let id = random_id()?;
        let metadata = publication(METADATA_NODE, (&id, NO_METADATA.into()), publisher);
        changes.push(edit(&context, metadata, transaction).await?);
        Ok(changes)
    }
}

fn publication<'a>(node: &'a str, item: (&'a str, String), publisher: &'a str) -> Edit<'a> {
    Edit {
        node,
        removed: Vec::new(),
        published: vec![item],
        publisher,
        published_at: unix_now(),
    }
}

/// The id of the picture that a vCard shows, which the newest metadata names and the data node holds. It prefers a PNG,
/// because other pictures can have a format that no vCard shows. A picture at a URL has no item. The id is empty when
/// the metadata is too large to parse or none of its pictures is stored, so that no vCard shows the avatar and the next
/// saved one changes it.
async fn current<T: PubsubReads>(
    owner: &AccountKey,
    transaction: &T,
) -> Result<Option<String>, Refusal> {
    let newest = transaction
        .pubsub_last_item(owner.as_str(), METADATA_NODE)
        .await
        .map_err(|error| pubsub_refusal(&error))?;
    let Some(item) = newest else {
        return Ok(None);
    };
    if item.payload.len() > MAX_METADATA_BYTES {
        return Ok(Some(String::new()));
    }
    let document = match parse_payload(&item.payload).await {
        Ok(document) => document,
        Err(Unreadable::Corrupt) => return Ok(None),
        Err(Unreadable::Overloaded) => return Err(Refusal::Overloaded),
    };
    let mut named = Vec::new();
    for node in document.value().resolve(document.arena())?.children()? {
        if let NodeRef::Element(info) = node?
            && (info.name(), info.namespace()) == ("info", METADATA_NODE)
            && info.attribute("url", "")?.is_none()
            && let Some(id) = info.attribute("id", "")?
        {
            named.push((info.attribute("type", "")? != Some("image/png"), id));
        }
    }
    if named.is_empty() {
        return Ok(None);
    }
    named.sort_by_key(|(is_other, _)| *is_other);
    let stored = transaction
        .pubsub_item_ids_before(
            owner.as_str(),
            DATA_NODE,
            None,
            NonZeroUsize::MAX,
            MAX_ID_BYTES,
        )
        .await
        .map_err(|error| pubsub_refusal(&error))?;
    let shown = named
        .into_iter()
        .map(|(_, id)| id)
        .find(|id| is_hash(id) && stored.items.iter().any(|(_, stored)| stored == id));
    Ok(Some(shown.unwrap_or_default().into()))
}

/// Whether the id can be the SHA-1 hash of a picture.
fn is_hash(id: &str) -> bool {
    id.len() == 40 && id.bytes().all(|byte| byte.is_ascii_hexdigit())
}

/// The picture of an item, unless its content is not what the id says.
async fn stored_picture<T: PubsubReads>(
    owner: &AccountKey,
    id: &str,
    transaction: &T,
) -> Result<Option<Picture>, Refusal> {
    let item = transaction
        .pubsub_item(owner.as_str(), DATA_NODE, id)
        .await
        .map_err(|error| pubsub_refusal(&error))?;
    let picture = item.and_then(|item| Picture::stored(&item.payload));
    Ok(picture.filter(|picture| picture.id.eq_ignore_ascii_case(id)))
}

#[cfg(test)]
mod tests {
    use std::error::Error;

    use futures_executor::block_on;

    use super::*;
    use crate::iq::{IqRequestType, IqScope};
    use crate::pep::notify::tests::{Harness, Refused};
    use crate::pep::tests::exchange_while;
    use crate::vcard;

    const DESK: &str = "alice@example.com/desk";
    const PHONE: &str = "alice@example.com/phone";
    const PHOTO_CARD: &str =
        "<vCard xmlns='vcard-temp'><FN>A</FN><PHOTO><BINVAL>iVBORw0KGgo=</BINVAL></PHOTO></vCard>";
    const TEXT_CARD: &str = "<vCard xmlns='vcard-temp'><FN>A</FN></vCard>";

    fn save(test: &Harness, card: &str) -> Result<Result<String, Refused>, Box<dyn Error>> {
        let kind = IqRequestType::Set;
        let iq = test.registry.iq();
        let handler = iq
            .find(IqScope::Account, kind, vcard::NAMESPACE, "vCard")
            .ok_or("missing route")?;
        let addresses = [DESK, "alice@example.com"];
        let wire = &*test.wire;
        let nothing = async || Ok(());
        let reply = exchange_while(
            handler.as_ref(),
            kind,
            addresses,
            card,
            &test.storage,
            (wire, wire),
            nothing,
        );
        Ok(block_on(reply)?
            .map(|(xml, _)| xml)
            .map_err(|error| Refused(error.condition().as_str())))
    }

    #[test]
    fn an_avatar_waits_until_earlier_changes_are_announced() -> Result<(), Box<dyn Error>> {
        let test = Harness::with(&["roster", "disco", "pep", "vcard"], None)?;
        test.online(PHONE, &["n", METADATA_NODE])?;
        for id in 1..=32 {
            test.publish("n", &id.to_string())??;
        }
        save(&test, TEXT_CARD)??;
        let saved = save(&test, PHOTO_CARD)?;
        assert_eq!(saved, Err(Refused("resource-constraint")));
        assert_eq!(test.run()?.len(), 32);
        save(&test, PHOTO_CARD)??;
        assert_eq!(test.run()?.len(), 1);
        Ok(())
    }
}
