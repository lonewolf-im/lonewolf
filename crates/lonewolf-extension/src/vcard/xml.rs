// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroUsize;

use lonewolf_storage::StorageErrorKind;
use lonewolf_storage::vcard::{MAX_VCARD_BYTES, VCardQuota};
use lonewolf_util::arena::{Arena, ArenaError, ArenaRead, ChunkAllocator, HandleError};
use lonewolf_xmpp::stanza::{
    BuildError, Element, ElementRef, NodeRef, StanzaErrorCondition, StanzaErrorText,
};

use super::{NAMESPACE, failure};
use crate::avatar::{PHOTO, Picture, base64_in};
use crate::delivery::HandlerError;
use crate::detached::{self, EncodeError, Inherited, SpaceError};
use crate::iq::XmlSpace;

const CEILING: NonZeroUsize = NonZeroUsize::new(MAX_VCARD_BYTES).unwrap();

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ProfileError {
    Invalid,
    Access,
}

fn validate<R: ArenaRead>(root: &ElementRef<'_, R>) -> Result<(), ProfileError> {
    if root.name() != "vCard" || root.namespace() != NAMESPACE {
        return Err(ProfileError::Invalid);
    }
    for node in root.children().map_err(|_| ProfileError::Access)? {
        if let NodeRef::Text(text) = node.map_err(|_| ProfileError::Access)?
            && !text
                .bytes()
                .all(|byte| matches!(byte, b' ' | b'\t' | b'\r' | b'\n'))
        {
            return Err(ProfileError::Invalid);
        }
    }
    detached::check_space(root).map_err(|error| match error {
        SpaceError::Invalid => ProfileError::Invalid,
        SpaceError::Access => ProfileError::Access,
    })
}

fn invalid_profile() -> HandlerError {
    HandlerError::described(
        StanzaErrorCondition::BadRequest,
        StanzaErrorText::Static(
            "vCard must contain profile elements without direct text and use valid xml:space values.",
        ),
    )
}

pub(super) async fn encode<A: ChunkAllocator>(
    payload: &ElementRef<'_, Arena<A>>,
    inherited_lang: Option<&str>,
    inherited_space: Option<XmlSpace>,
    quota: VCardQuota,
    keeps_photo: bool,
    scratch: &mut Arena<A>,
) -> Result<String, HandlerError> {
    if payload.name() != "vCard" || payload.namespace() != NAMESPACE {
        return Err(StanzaErrorCondition::InternalServerError.into());
    }
    validate(payload).map_err(|error| match error {
        ProfileError::Invalid => invalid_profile(),
        ProfileError::Access => HandlerError::from(StanzaErrorCondition::InternalServerError),
    })?;
    let limit = quota.max_bytes.min(CEILING);
    detached::encode(
        payload,
        Inherited {
            lang: inherited_lang,
            space: inherited_space,
        },
        limit.get(),
        Some(limit),
        scratch,
        (!keeps_photo).then_some(PHOTO),
        |root| validate(root).is_ok(),
    )
    .await
    .map_err(|error| match error {
        EncodeError::InvalidSpace => invalid_profile(),
        EncodeError::InheritedSpace => HandlerError::described(
            StanzaErrorCondition::BadRequest,
            StanzaErrorText::Static("vCard must use an xml:space value of default or preserve."),
        ),
        EncodeError::TooLarge { limit } => byte_quota(limit),
        EncodeError::TooManyAttributes => {
            structural("vCard has too many XML attributes. Reduce the profile's XML attributes.")
        }
        EncodeError::Build(error) => build_error(error),
        EncodeError::Internal => StanzaErrorCondition::InternalServerError.into(),
    })
}

/// The first photo of the card that has data.
pub(super) fn picture<R: ArenaRead>(
    card: &ElementRef<'_, R>,
) -> Result<Option<Picture>, HandlerError> {
    let base64 = photo_data(card).map_err(|_| StanzaErrorCondition::InternalServerError)?;
    let picture = base64.map(|base64| {
        Picture::read(base64).ok_or(HandlerError::described(
            StanzaErrorCondition::NotAcceptable,
            StanzaErrorText::Static(
                "The photo of a vCard must be a PNG, JPEG, GIF or WebP picture in Base64.",
            ),
        ))
    });
    picture.transpose()
}

fn photo_data<R: ArenaRead>(card: &ElementRef<'_, R>) -> Result<Option<String>, HandleError> {
    for node in card.children()? {
        if let NodeRef::Element(photo) = node?
            && (photo.name(), photo.namespace()) == (PHOTO, NAMESPACE)
            && let Some(data) = photo.child("BINVAL", NAMESPACE)?
        {
            let base64 = base64_in(&data)?;
            if !base64.is_empty() {
                return Ok(Some(base64));
            }
        }
    }
    Ok(None)
}

/// Makes `picture` the only photo of a card in `response`, unless the card is then too large to send or to build.
pub(super) fn with_photo<A: ChunkAllocator>(
    card: &Element,
    picture: Option<&Picture>,
    quota: VCardQuota,
    response: &mut Arena<A>,
) -> Result<Element, BuildError> {
    let rest = card
        .derive_in(response)?
        .remove_children(PHOTO, NAMESPACE)?
        .build()?;
    let Some(picture) = picture else {
        return Ok(rest);
    };
    let whole = picture
        .photo_in(response)
        .and_then(|photo| rest.derive_in(response)?.child(photo)?.build());
    match whole {
        Ok(whole) if detached::fits(&whole.resolve(response)?, quota.max_bytes.get()) => Ok(whole),
        Ok(_)
        | Err(
            BuildError::Allocation(ArenaError::ArenaLimitExceeded | ArenaError::CapacityOverflow)
            | BuildError::TreeLimitExceeded,
        ) => Ok(rest),
        Err(error) => Err(error),
    }
}

pub(super) async fn decode<A: ChunkAllocator>(
    xml: &str,
    response: &mut Arena<A>,
) -> Result<Element, HandlerError> {
    let corrupt = || failure(StorageErrorKind::CorruptData, "vcard_decode");
    let parsed = detached::parse(xml, CEILING).await.map_err(|_| corrupt())?;
    let root = parsed
        .value()
        .resolve(parsed.arena())
        .map_err(|_| corrupt())?;
    validate(&root).map_err(|_| corrupt())?;
    // A document stored before encoding left out the stream namespace still declares it.
    root.clone_without_stream_in(response).map_err(build_error)
}

pub(super) fn byte_quota(max: usize) -> HandlerError {
    HandlerError::described(
        StanzaErrorCondition::ResourceConstraint,
        StanzaErrorText::Limit {
            prefix: "vCard exceeds the ",
            max,
            suffix: "-byte limit, including XML and Base64 data. Use a smaller avatar or reduce profile data.",
        },
    )
}

fn structural(text: &'static str) -> HandlerError {
    HandlerError::described(
        StanzaErrorCondition::ResourceConstraint,
        StanzaErrorText::Static(text),
    )
}

pub(super) fn build_error(error: BuildError) -> HandlerError {
    match error {
        BuildError::Allocation(ArenaError::ArenaLimitExceeded | ArenaError::CapacityOverflow) => {
            structural(
                "vCard exceeds the XML processing memory limit. Simplify the profile's XML structure.",
            )
        }
        BuildError::Allocation(_) => StanzaErrorCondition::ResourceConstraint.into(),
        BuildError::TreeLimitExceeded => structural(
            "vCard exceeds the XML tree depth or node limit. Simplify the profile's XML structure.",
        ),
        _ => StanzaErrorCondition::InternalServerError.into(),
    }
}

#[cfg(test)]
mod output_tests {
    use super::build_error;
    use lonewolf_util::arena::{AllocationError, ArenaError};
    use lonewolf_xmpp::stanza::{BuildError, StanzaErrorCondition, StanzaErrorText};

    #[test]
    fn memory_budget_and_allocator_failures_have_distinct_descriptions() {
        for error in [ArenaError::ArenaLimitExceeded, ArenaError::CapacityOverflow] {
            let error = build_error(BuildError::Allocation(error));
            assert_eq!(error.condition(), StanzaErrorCondition::ResourceConstraint);
            assert_eq!(
                error.text(),
                StanzaErrorText::Static(
                    "vCard exceeds the XML processing memory limit. Simplify the profile's XML structure."
                )
            );
        }
        for error in [
            AllocationError::Exhausted,
            AllocationError::UnsupportedLayout,
        ] {
            let error = build_error(BuildError::Allocation(ArenaError::Allocation(error)));
            assert_eq!(error.condition(), StanzaErrorCondition::ResourceConstraint);
            assert_eq!(
                error.text(),
                StanzaErrorCondition::ResourceConstraint.default_text()
            );
            assert!(error.failure().is_none());
        }
    }
}
