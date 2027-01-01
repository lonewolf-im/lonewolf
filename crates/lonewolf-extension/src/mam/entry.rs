// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroUsize;

use lonewolf_util::arena::{Arena, ArenaConfig, ArenaRead, ChunkAllocator};
use lonewolf_xmpp::stanza::{
    BuildError, CLIENT_NAMESPACE, Element, ElementRef, MessageType, NodeRef, StanzaRef, StanzaType,
    XML_NAMESPACE,
};

use crate::archive::{ArchiveDirection, ArchiveRequest};
use crate::delivery::DeliveryError;
use crate::mam::query::Render;
use crate::record::{field, field_len, framed, utf8};
use crate::retained::{RetainError, pause, retain};

pub(crate) const MAX_PAYLOAD_BYTES: NonZeroUsize = NonZeroUsize::new(1_048_576).unwrap();

/// Bounds a document by the length of its message, because each child declares again every namespace that the message
/// declares once. Otherwise a few short messages could fill an archive.
const MAX_GROWTH: usize = 2;
/// Small enough that a flood of short messages at the stanza rate fills an archive slower than plain text does.
const GROWTH_ALLOWANCE: NonZeroUsize = NonZeroUsize::new(4_096).unwrap();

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
    pub(crate) fn encode(&self) -> Vec<u8> {
        let texts = [
            (FROM, Some(self.from)),
            (TO, Some(self.to)),
            (ID, self.id),
            (LANG, self.lang),
        ];
        let texts = texts
            .iter()
            .filter_map(|(tag, text)| Some((*tag, (*text)?)));
        let length = texts
            .clone()
            .map(|(_, text)| field_len(text.len()))
            .sum::<usize>();
        let mut output = Vec::with_capacity(2 * field_len(1) + length);
        field(&mut output, DIRECTION, &[direction_code(self.direction)]);
        field(&mut output, KIND, &[kind_code(self.kind)]);
        for (tag, text) in texts {
            field(&mut output, tag, text.as_bytes());
        }
        output
    }

    /// Skips fields and trailing bytes that it does not know, so that a record from a later version still decodes.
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

pub(super) struct AccountRenderer;

impl<A: ChunkAllocator> Render<A> for AccountRenderer {
    fn matches(&self, meta: &[u8], full: &str) -> bool {
        AccountMeta::decode(meta).is_some_and(|meta| meta.from == full || meta.to == full)
    }

    fn message<R: ArenaRead>(
        &self,
        meta: &[u8],
        content: Option<&ElementRef<'_, R>>,
        arena: &mut Arena<A>,
    ) -> Result<Option<Element>, BuildError> {
        let Some(meta) = AccountMeta::decode(meta) else {
            return Ok(None);
        };
        let mut children = Vec::new();
        if let Some(content) = content {
            let copy = content.clone_in(arena)?;
            for node in copy.resolve(&*arena)?.children()? {
                if let NodeRef::Element(child) = node? {
                    children.push(child.handle());
                }
            }
        }
        let mut message = Element::builder_in("message", CLIENT_NAMESPACE, arena)?
            .attribute("from", "", meta.from)?
            .attribute("to", "", meta.to)?;
        if let Some(id) = meta.id {
            message = message.attribute("id", "", id)?;
        }
        if let Some(kind) = StanzaType::Message(meta.kind).as_str() {
            message = message.attribute("type", "", kind)?;
        }
        if let Some(lang) = meta.lang {
            message = message.attribute("lang", XML_NAMESPACE, lang)?;
        }
        for child in children {
            message = message.child(child)?;
        }
        message.build().map(Some)
    }
}

fn payload_limit<R: ArenaRead>(message: &StanzaRef<'_, R>) -> Result<NonZeroUsize, DeliveryError> {
    let written = message
        .written_len_as(message.namespace(), MAX_PAYLOAD_BYTES.get())
        .map_err(|_| DeliveryError)?;
    Ok(GROWTH_ALLOWANCE
        .saturating_add(written.saturating_mul(MAX_GROWTH))
        .min(MAX_PAYLOAD_BYTES))
}

/// The message's children as a retained document.
pub(super) async fn payload<A: ChunkAllocator + Clone>(
    request: &ArchiveRequest<'_, A>,
    scratch: &mut Arena<A>,
) -> Result<String, RetainError> {
    let stanza = request.stanza;
    let view = stanza.resolve().map_err(DeliveryError::from)?;
    let limit = payload_limit(&view)?;
    pause(limit.get()).await;
    let mut build = Arena::try_new_in(ArenaConfig::default(), stanza.allocator().clone())
        .map_err(DeliveryError::from)?;
    if stanza.wipes_on_release() {
        build.wipe_on_release();
    }
    retain(&view, |_, _| true, limit, &mut build, scratch).await
}
