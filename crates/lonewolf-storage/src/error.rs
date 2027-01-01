// SPDX-License-Identifier: Apache-2.0

use std::error::Error;
use std::fmt;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StorageErrorKind {
    Unavailable,
    CorruptData,
    UnsupportedVersion,
    /// The write may have committed; an error does not imply rollback.
    CommitUnknown,
    Other,
}

impl StorageErrorKind {
    pub const ALL: [Self; 5] = [
        Self::Unavailable,
        Self::CorruptData,
        Self::UnsupportedVersion,
        Self::CommitUnknown,
        Self::Other,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Unavailable => "unavailable",
            Self::CorruptData => "corrupt_data",
            Self::UnsupportedVersion => "unsupported_version",
            Self::CommitUnknown => "commit_unknown",
            Self::Other => "other",
        }
    }
}

/// Omits backend details from [`Debug`](fmt::Debug) and [`Display`](fmt::Display).
///
/// The source chain can contain credentials or account identifiers and must
/// not be logged without redaction.
pub struct StorageError {
    kind: StorageErrorKind,
    source: Option<Box<dyn Error + Send + Sync>>,
}

impl StorageError {
    pub fn new(kind: StorageErrorKind) -> Self {
        Self { kind, source: None }
    }

    pub fn with_source(kind: StorageErrorKind, source: impl Error + Send + Sync + 'static) -> Self {
        Self {
            kind,
            source: Some(Box::new(source)),
        }
    }

    pub fn kind(&self) -> StorageErrorKind {
        self.kind
    }
}

impl fmt::Debug for StorageError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StorageError")
            .field("kind", &self.kind)
            .finish_non_exhaustive()
    }
}

impl fmt::Display for StorageError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self.kind {
            StorageErrorKind::Unavailable => "storage unavailable",
            StorageErrorKind::CorruptData => "stored data is invalid",
            StorageErrorKind::UnsupportedVersion => "stored data version is not supported",
            StorageErrorKind::CommitUnknown => "storage commit outcome is unknown",
            StorageErrorKind::Other => "storage operation failed",
        })
    }
}

impl Error for StorageError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.source.as_deref().map(|source| source as &dyn Error)
    }
}

/// Implements `Display`, `Error` and `From<StorageError>` for a domain error with a `Storage` variant.
macro_rules! domain_error {
    ($error:ident, $storage:literal, { $($variant:ident => $message:literal),+ $(,)? }) => {
        impl std::fmt::Display for $error {
            fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                match self {
                    $(Self::$variant => formatter.write_str($message),)+
                    Self::Storage(error) => write!(formatter, concat!($storage, ": {}"), error),
                }
            }
        }

        impl std::error::Error for $error {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                match self {
                    $(Self::$variant)|+ => None,
                    Self::Storage(error) => Some(error),
                }
            }
        }

        impl From<$crate::StorageError> for $error {
            fn from(error: $crate::StorageError) -> Self {
                Self::Storage(error)
            }
        }
    };
}

pub(crate) use domain_error;

#[cfg(test)]
mod tests {
    use std::error::Error;

    use super::{StorageError, StorageErrorKind};
    use crate::account::AccountError;
    use crate::archive::ArchiveError;
    use crate::blocking::BlockError;
    use crate::muc::MucRoomError;
    use crate::offline::OfflineError;
    use crate::private::PrivateXmlError;
    use crate::pubsub::PubsubError;
    use crate::roster::RosterError;
    use crate::vcard::VCardError;

    fn storage() -> StorageError {
        StorageError::new(StorageErrorKind::Unavailable)
    }

    #[test]
    fn domain_errors_keep_their_messages_and_sources() {
        let cases: [(Box<dyn Error>, &str, bool); 32] = [
            (
                Box::new(AccountError::AlreadyExists),
                "account already exists",
                false,
            ),
            (Box::new(AccountError::NotFound), "account not found", false),
            (
                Box::new(AccountError::UnsupportedIterations),
                "SCRAM iteration count is not supported",
                false,
            ),
            (
                Box::new(AccountError::from(storage())),
                "account storage failed: storage unavailable",
                true,
            ),
            (
                Box::new(RosterError::ValueTooLarge),
                "roster value is too large",
                false,
            ),
            (
                Box::new(RosterError::PendingLimitExceeded),
                "pending subscription request limit reached",
                false,
            ),
            (
                Box::new(RosterError::QuotaExceeded),
                "roster quota exceeded",
                false,
            ),
            (
                Box::new(RosterError::NoAccount),
                "roster owner has no account",
                false,
            ),
            (
                Box::new(RosterError::from(storage())),
                "roster storage failed: storage unavailable",
                true,
            ),
            (
                Box::new(OfflineError::NoAccount),
                "offline message owner has no account",
                false,
            ),
            (
                Box::new(OfflineError::ValueTooLarge),
                "offline message value is too large",
                false,
            ),
            (
                Box::new(OfflineError::from(storage())),
                "offline message storage failed: storage unavailable",
                true,
            ),
            (
                Box::new(ArchiveError::InvalidName),
                "archive name or peer is empty or too long",
                false,
            ),
            (
                Box::new(ArchiveError::from(storage())),
                "archive storage failed: storage unavailable",
                true,
            ),
            (
                Box::new(BlockError::NoAccount),
                "blocklist owner has no account",
                false,
            ),
            (
                Box::new(BlockError::QuotaExceeded),
                "blocklist exceeds the account quota",
                false,
            ),
            (
                Box::new(BlockError::from(storage())),
                "blocklist storage failed: storage unavailable",
                true,
            ),
            (
                Box::new(MucRoomError::TooLarge),
                "MUC room data exceeds its byte limit",
                false,
            ),
            (
                Box::new(MucRoomError::from(storage())),
                "MUC room storage failed: storage unavailable",
                true,
            ),
            (
                Box::new(PrivateXmlError::NoAccount),
                "private XML owner has no account",
                false,
            ),
            (
                Box::new(PrivateXmlError::QuotaExceeded),
                "private XML exceeds the account quota",
                false,
            ),
            (
                Box::new(PrivateXmlError::from(storage())),
                "private XML storage failed: storage unavailable",
                true,
            ),
            (
                Box::new(PubsubError::NodeExists),
                "pubsub node already exists",
                false,
            ),
            (
                Box::new(PubsubError::NodeMissing),
                "pubsub node does not exist",
                false,
            ),
            (
                Box::new(PubsubError::NodeLimit),
                "pubsub service reached its node limit",
                false,
            ),
            (
                Box::new(PubsubError::ByteLimit),
                "pubsub service exceeds its byte limit",
                false,
            ),
            (
                Box::new(PubsubError::SubscriptionLimit),
                "pubsub node reached its subscription limit",
                false,
            ),
            (
                Box::new(PubsubError::TooLarge),
                "pubsub id or node record exceeds its byte limit",
                false,
            ),
            (
                Box::new(PubsubError::from(storage())),
                "pubsub storage failed: storage unavailable",
                true,
            ),
            (
                Box::new(VCardError::NoAccount),
                "vCard owner has no account",
                false,
            ),
            (
                Box::new(VCardError::QuotaExceeded),
                "vCard exceeds the byte limit",
                false,
            ),
            (
                Box::new(VCardError::from(storage())),
                "vCard storage failed: storage unavailable",
                true,
            ),
        ];
        for (error, message, has_source) in cases {
            assert_eq!(error.to_string(), message);
            assert_eq!(error.source().is_some(), has_source, "{message}");
        }
    }
}
