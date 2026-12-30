// SPDX-License-Identifier: Apache-2.0

//! Keeps the hash of the avatar in presence (XEP-0153) right for the client, as XEP-0398 §4 asks.

use lonewolf_storage::Storage;
use lonewolf_storage::account::AccountKey;
use lonewolf_util::arena::{Arena, ArenaRead, ChunkAllocator, HandleError};
use lonewolf_xmpp::stanza::{
    BuildError, Element, NodeRef, Stanza, StanzaErrorCondition, StanzaRef,
};

use super::VCard;
use crate::avatar::AvatarHash;
use crate::presence::{PresenceDecorator, PresenceFuture, PresenceScope};

pub(super) const UPDATE: &str = "x";
pub(super) const UPDATE_NAMESPACE: &str = "vcard-temp:x:update";
const PHOTO: &str = "photo";

/// What the updates in a presence say, taken together.
#[derive(Default)]
struct Sent {
    /// The user has no avatar, or does not want to show it.
    empty_photo: bool,
    hash: bool,
}

impl Sent {
    fn read<R: ArenaRead>(presence: &StanzaRef<'_, R>) -> Result<Self, HandleError> {
        let mut sent = Self::default();
        for update in presence.children()? {
            let update = update?;
            if (update.name(), update.namespace()) != (UPDATE, UPDATE_NAMESPACE) {
                continue;
            }
            for node in update.children()? {
                if let NodeRef::Element(photo) = node?
                    && (photo.name(), photo.namespace()) == (PHOTO, UPDATE_NAMESPACE)
                {
                    let mut is_empty = true;
                    for node in photo.children()? {
                        is_empty &= matches!(node?, NodeRef::Text(text) if text.trim().is_empty());
                    }
                    sent.empty_photo |= is_empty;
                    sent.hash |= !is_empty;
                }
            }
        }
        Ok(sent)
    }
}

/// Builds the update with this content of its photo, or without a photo.
fn update_in<A: ChunkAllocator>(
    photo: Option<&str>,
    arena: &mut Arena<A>,
) -> Result<Element, BuildError> {
    let photo = photo
        .map(|hash| {
            Element::builder_in(PHOTO, UPDATE_NAMESPACE, arena)?
                .text(hash)?
                .build()
        })
        .transpose()?;
    let mut update = Element::builder_in(UPDATE, UPDATE_NAMESPACE, arena)?;
    if let Some(photo) = photo {
        update = update.child(photo)?;
    }
    update.build()
}

impl<A: ChunkAllocator, S: Storage> PresenceDecorator<A, S> for VCard<A, S> {
    fn decorate<'a>(
        &'a self,
        owner: &'a AccountKey,
        presence: Stanza,
        scope: PresenceScope,
        transaction: &'a S::Read,
        arena: &'a mut Arena<A>,
    ) -> PresenceFuture<'a, Option<Element>> {
        Box::pin(async move {
            let Some(avatars) = self.avatars.avatars(owner.domain()) else {
                return Ok(None);
            };
            let sent = presence
                .resolve(arena)
                .and_then(|presence| Sent::read(&presence))
                .map_err(|_| StanzaErrorCondition::InternalServerError)?;
            let avatar = avatars.hash(owner, scope, transaction).await?;
            let photo = match &avatar {
                AvatarHash::Missing => return Ok(None),
                AvatarHash::Hidden if !sent.hash => return Ok(None),
                _ if sent.empty_photo => Some(""),
                AvatarHash::Hidden => None,
                AvatarHash::Known(hash) => Some(&**hash),
            };
            update_in(photo, arena)
                .map(Some)
                .map_err(|_| StanzaErrorCondition::InternalServerError.into())
        })
    }
}
