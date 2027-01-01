// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroUsize;

use lonewolf_util::arena::{Arena, ArenaConfig, ChunkAllocator};
use lonewolf_xmpp::stanza::MessageType;

use crate::archive::{ArchiveDirection, ArchiveRequest, stanza_ids_by};
use crate::delivery::DeliveryError;
use crate::record::field;
#[cfg(test)]
use crate::record::{framed, utf8};
use crate::retained::{RetainError, Skip, retain};

pub(crate) const MAX_PAYLOAD_BYTES: NonZeroUsize = NonZeroUsize::new(1_048_576).unwrap();

const DIRECTION: u8 = 1;
const KIND: u8 = 2;
const FROM: u8 = 3;
const TO: u8 = 4;
const ID: u8 = 5;
const LANG: u8 = 6;

/// The attributes of an archived message. `from` and `to` are the addresses that the server routed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct AccountMeta<'a> {
    pub(crate) direction: ArchiveDirection,
    pub(crate) kind: MessageType,
    pub(crate) from: &'a str,
    pub(crate) to: &'a str,
    pub(crate) id: Option<&'a str>,
    pub(crate) lang: Option<&'a str>,
}

const fn direction_code(direction: ArchiveDirection) -> u8 {
    match direction {
        ArchiveDirection::Sent => 0,
        ArchiveDirection::Received => 1,
    }
}

const fn kind_code(kind: MessageType) -> u8 {
    match kind {
        MessageType::Normal => 0,
        MessageType::Chat => 1,
        MessageType::Groupchat => 2,
        MessageType::Headline => 3,
        MessageType::Error => 4,
    }
}

impl AccountMeta<'_> {
    pub(crate) fn encode(&self, output: &mut Vec<u8>) {
        field(output, DIRECTION, &[direction_code(self.direction)]);
        field(output, KIND, &[kind_code(self.kind)]);
        for (tag, value) in [
            (FROM, Some(self.from)),
            (TO, Some(self.to)),
            (ID, self.id),
            (LANG, self.lang),
        ] {
            if let Some(value) = value {
                field(output, tag, value.as_bytes());
            }
        }
    }

    /// Skips fields and trailing bytes that it does not know, so that a record from a later version still decodes.
    #[cfg(test)]
    pub(crate) fn decode(bytes: &[u8]) -> Option<AccountMeta<'_>> {
        let (mut direction, mut kind) = (None, None);
        let (mut from, mut to, mut id, mut lang) = (None, None, None, None);
        for (tag, value) in framed(bytes).map_while(Result::ok) {
            match tag {
                DIRECTION => {
                    direction = [ArchiveDirection::Sent, ArchiveDirection::Received]
                        .into_iter()
                        .find(|direction| value == [direction_code(*direction)]);
                }
                KIND => {
                    kind = [
                        MessageType::Normal,
                        MessageType::Chat,
                        MessageType::Groupchat,
                        MessageType::Headline,
                        MessageType::Error,
                    ]
                    .into_iter()
                    .find(|kind| value == [kind_code(*kind)]);
                }
                FROM => from = Some(utf8(value).ok()?),
                TO => to = Some(utf8(value).ok()?),
                ID => id = Some(utf8(value).ok()?),
                LANG => lang = Some(utf8(value).ok()?),
                _ => {}
            }
        }
        Some(AccountMeta {
            direction: direction?,
            kind: kind?,
            from: from?,
            to: to?,
            id,
            lang,
        })
    }
}

/// The message's children as a retained document, less every stanza ID that names the archive's owner.
pub(super) async fn payload<A: ChunkAllocator + Clone>(
    request: &ArchiveRequest<'_, A>,
    scratch: &mut Arena<A>,
) -> Result<String, RetainError> {
    let stanza = request.stanza;
    let arena = || Arena::try_new_in(ArenaConfig::default(), stanza.allocator().clone());
    let view = stanza.resolve().map_err(DeliveryError::from)?;
    let claims = stanza_ids_by(&view, &[request.owner.as_str()], || Ok(arena()?))?;
    let mut skip = Skip::new(&claims);
    let mut build = arena().map_err(DeliveryError::from)?;
    if stanza.wipes_on_release() {
        build.wipe_on_release();
    }
    retain(
        &view,
        |_, _| skip.keeps_next(),
        MAX_PAYLOAD_BYTES,
        &mut build,
        scratch,
    )
    .await
}
