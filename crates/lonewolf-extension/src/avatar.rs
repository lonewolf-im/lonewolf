// SPDX-License-Identifier: Apache-2.0

//! One avatar for the clients of personal eventing (XEP-0084) and those of vCards (XEP-0153). Personal eventing stores
//! it, and the vCard shows it as its photo (XEP-0398 §5.2).

use std::fmt::Write;
use std::sync::{Arc, OnceLock};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use lonewolf_storage::Storage;
use lonewolf_storage::account::AccountKey;
use lonewolf_util::arena::{Arena, ArenaRead, ChunkAllocator, HandleError};
use lonewolf_xmpp::jid::JidRef;
use lonewolf_xmpp::stanza::{BuildError, Element, ElementRef, NodeRef};
use sha1::{Digest, Sha1};

use crate::delivery::{HandlerError, HostLookup};
use crate::iq::IqRequest;
use crate::presence::PresenceScope;
use crate::{Effects, ExtensionFuture, vcard};

pub(crate) const PHOTO: &str = "PHOTO";

/// A picture in a format that clients can show.
pub(crate) struct Picture {
    /// The SHA-1 hash of the bytes in lowercase hexadecimal digits.
    pub(crate) id: String,
    media_type: &'static str,
    bytes: usize,
    /// Without white space.
    base64: String,
}

impl Picture {
    /// Reads Base64 without white space. Returns `None` when it is not valid or holds no known picture.
    pub(crate) fn read(base64: String) -> Option<Self> {
        let bytes = STANDARD.decode(&base64).ok()?;
        let media_type = media_type(&bytes)?;
        let mut id = String::with_capacity(40);
        for byte in Sha1::digest(&bytes) {
            write!(id, "{byte:02x}").ok()?;
        }
        Some(Self {
            id,
            media_type,
            bytes: bytes.len(),
            base64,
        })
    }

    /// Reads the payload of a stored item without a parser, which would take many times as long for markup as for text.
    /// Any markup in it makes the Base64 invalid.
    pub(crate) fn stored(data: &str) -> Option<Self> {
        let (_, content) = data.split_once('>')?;
        let (text, _) = content.rsplit_once("</")?;
        // The serializer writes a carriage return like this.
        let lines = text.split("&#xD;").flat_map(str::split_ascii_whitespace);
        Self::read(lines.collect())
    }

    /// The payload with the data as it is stored.
    pub(crate) fn data(&self) -> String {
        format!(
            r#"<data xmlns="urn:xmpp:avatar:data" xml:lang="" xml:space="default">{}</data>"#,
            self.base64
        )
    }

    /// The payload with the metadata as it is stored.
    pub(crate) fn metadata(&self) -> String {
        format!(
            r#"<metadata xmlns="urn:xmpp:avatar:metadata" xml:lang="" xml:space="default"><info bytes="{}" id="{}" type="{}"/></metadata>"#,
            self.bytes, self.id, self.media_type
        )
    }

    pub(crate) fn photo_in<A: ChunkAllocator>(
        &self,
        arena: &mut Arena<A>,
    ) -> Result<Element, BuildError> {
        let mut field = |name, text| {
            Element::builder_in(name, vcard::NAMESPACE, arena)?
                .text(text)?
                .build()
        };
        let media_type = field("TYPE", self.media_type)?;
        let data = field("BINVAL", &self.base64)?;
        Element::builder_in(PHOTO, vcard::NAMESPACE, arena)?
            .child(media_type)?
            .child(data)?
            .build()
    }
}

/// Looks at the content, because clients also name a wrong type.
fn media_type(bytes: &[u8]) -> Option<&'static str> {
    const SIGNATURES: [(&[u8], &str); 4] = [
        (b"\x89PNG\r\n\x1a\n", "image/png"),
        (b"\xff\xd8\xff", "image/jpeg"),
        (b"GIF87a", "image/gif"),
        (b"GIF89a", "image/gif"),
    ];
    if bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WEBP") {
        return Some("image/webp");
    }
    let mut known = SIGNATURES.into_iter();
    known.find_map(|(signature, name)| bytes.starts_with(signature).then_some(name))
}

/// The Base64 in an element, which can hold line breaks.
pub(crate) fn base64_in<R: ArenaRead>(element: &ElementRef<'_, R>) -> Result<String, HandleError> {
    let mut base64 = String::new();
    for node in element.children()? {
        if let NodeRef::Text(text) = node? {
            base64.extend(text.split_ascii_whitespace());
        }
    }
    Ok(base64)
}

/// What the receivers of a presence may know of an avatar.
pub(crate) enum AvatarHash {
    /// The vCard shows no avatar to anyone.
    Missing,
    /// Not all of them may see the avatar.
    Hidden,
    /// In lowercase hexadecimal digits.
    Known(String),
}

/// Keeps the avatars of the hosts that it serves.
pub(crate) trait Avatars<A: ChunkAllocator, S: Storage>: Send + Sync {
    fn serves(&self, host: &str) -> bool;

    /// The avatar of the owner, or `None` when there is none that the reader may see.
    fn show<'a>(
        &'a self,
        owner: &'a AccountKey,
        reader: JidRef<'a>,
        transaction: &'a S::Read,
    ) -> ExtensionFuture<'a, Result<Option<Picture>, HandlerError>>;

    /// The hash of the avatar that [`Self::show`] shows, for a presence of the owner. Does not read the picture, so the
    /// avatar can still have a content that no vCard shows.
    fn hash<'a>(
        &'a self,
        owner: &'a AccountKey,
        scope: PresenceScope,
        transaction: &'a S::Read,
    ) -> ExtensionFuture<'a, Result<AvatarHash, HandlerError>>;

    /// Makes `picture` the avatar of the owner, who sent `request`, or removes the avatar. Drop the transaction when
    /// this fails.
    fn replace<'a>(
        &'a self,
        owner: &'a AccountKey,
        request: &'a IqRequest<'a, A>,
        picture: Option<Picture>,
        transaction: &'a mut S::Write,
        hosts: &'a dyn HostLookup,
    ) -> ExtensionFuture<'a, Result<Effects<A>, HandlerError>>;
}

/// Joins vCards to avatars. Filled while the extensions are built and only read once they are registered.
pub(crate) struct AvatarLink<A, S>(OnceLock<Arc<dyn Avatars<A, S>>>);

impl<A, S> Default for AvatarLink<A, S> {
    fn default() -> Self {
        Self(OnceLock::new())
    }
}

impl<A: ChunkAllocator, S: Storage> AvatarLink<A, S> {
    pub(crate) fn keep(&self, avatars: Arc<dyn Avatars<A, S>>) {
        self.0.get_or_init(|| avatars);
    }

    /// Returns `None` on a host where the vCard keeps the photo itself.
    pub(crate) fn avatars(&self, host: &str) -> Option<&dyn Avatars<A, S>> {
        let avatars = self.0.get()?;
        avatars.serves(host).then_some(&**avatars)
    }
}
