// SPDX-License-Identifier: Apache-2.0

use std::io;

use lonewolf_storage::account::AccountKeyError;
use lonewolf_util::arena::{ArenaError, HandleError};
use lonewolf_xmpp::jid::JidError;
use lonewolf_xmpp::parser::ParseError;
use lonewolf_xmpp::stanza::BuildError;
use lonewolf_xmpp::stream::StreamErrorCondition;

use crate::router::local::RetireCause;
use crate::stages::StageFailure;
use crate::xml_stream::parse::{ParseFailure, classify_parse_error};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CloseOutcome {
    StreamEnd,
    PeerError(StreamErrorCondition),
    ClosingTimeout,
    SystemShutdown,
    Eof,
    UnsupportedInput,
    UnsupportedStanzaType,
    SizeLimitExceeded,
    ParserLimitExceeded,
    ParserError,
    HostUnknown,
    InvalidTo,
    UnsupportedVersion,
    InvalidNamespace,
    BadNamespacePrefix,
    InvalidFrom,
    InvalidLanguage,
    InvalidXml,
    NotWellFormed,
    RestrictedXml,
    UnsupportedEncoding,
    StartTlsRejected,
    TlsFailure,
    CertificateInvalid,
    NoAuthenticationMechanism,
    AuthenticationTimeout,
    BindingTimeout,
    BindingAttemptsExceeded,
    EstablishmentTimeout,
    AuthenticationAttemptsExceeded,
    ChannelBindingReused,
    AccountDeleted,
    MailboxOverflow,
    InternalError,
    TransportError,
    StalledWrite,
}

impl CloseOutcome {
    /// Declaration order; `PeerError` stands for every peer condition.
    pub(crate) const ALL: [Self; 36] = [
        Self::StreamEnd,
        Self::PeerError(StreamErrorCondition::UndefinedCondition),
        Self::ClosingTimeout,
        Self::SystemShutdown,
        Self::Eof,
        Self::UnsupportedInput,
        Self::UnsupportedStanzaType,
        Self::SizeLimitExceeded,
        Self::ParserLimitExceeded,
        Self::ParserError,
        Self::HostUnknown,
        Self::InvalidTo,
        Self::UnsupportedVersion,
        Self::InvalidNamespace,
        Self::BadNamespacePrefix,
        Self::InvalidFrom,
        Self::InvalidLanguage,
        Self::InvalidXml,
        Self::NotWellFormed,
        Self::RestrictedXml,
        Self::UnsupportedEncoding,
        Self::StartTlsRejected,
        Self::TlsFailure,
        Self::CertificateInvalid,
        Self::NoAuthenticationMechanism,
        Self::AuthenticationTimeout,
        Self::BindingTimeout,
        Self::BindingAttemptsExceeded,
        Self::EstablishmentTimeout,
        Self::AuthenticationAttemptsExceeded,
        Self::ChannelBindingReused,
        Self::AccountDeleted,
        Self::MailboxOverflow,
        Self::InternalError,
        Self::TransportError,
        Self::StalledWrite,
    ];

    pub(crate) const COUNT: usize = Self::ALL.len();

    pub(crate) fn index(self) -> usize {
        match self {
            Self::StreamEnd => 0,
            Self::PeerError(_) => 1,
            Self::ClosingTimeout => 2,
            Self::SystemShutdown => 3,
            Self::Eof => 4,
            Self::UnsupportedInput => 5,
            Self::UnsupportedStanzaType => 6,
            Self::SizeLimitExceeded => 7,
            Self::ParserLimitExceeded => 8,
            Self::ParserError => 9,
            Self::HostUnknown => 10,
            Self::InvalidTo => 11,
            Self::UnsupportedVersion => 12,
            Self::InvalidNamespace => 13,
            Self::BadNamespacePrefix => 14,
            Self::InvalidFrom => 15,
            Self::InvalidLanguage => 16,
            Self::InvalidXml => 17,
            Self::NotWellFormed => 18,
            Self::RestrictedXml => 19,
            Self::UnsupportedEncoding => 20,
            Self::StartTlsRejected => 21,
            Self::TlsFailure => 22,
            Self::CertificateInvalid => 23,
            Self::NoAuthenticationMechanism => 24,
            Self::AuthenticationTimeout => 25,
            Self::BindingTimeout => 26,
            Self::BindingAttemptsExceeded => 27,
            Self::EstablishmentTimeout => 28,
            Self::AuthenticationAttemptsExceeded => 29,
            Self::ChannelBindingReused => 30,
            Self::AccountDeleted => 31,
            Self::MailboxOverflow => 32,
            Self::InternalError => 33,
            Self::TransportError => 34,
            Self::StalledWrite => 35,
        }
    }

    pub(super) fn is_phase_timeout(self) -> bool {
        matches!(
            self,
            Self::EstablishmentTimeout | Self::AuthenticationTimeout | Self::BindingTimeout
        )
    }

    pub(super) fn from_io_error(error: &io::Error) -> Self {
        if super::renegotiation::is_detected(error) {
            Self::TlsFailure
        } else {
            Self::TransportError
        }
    }

    pub(super) fn from_parse_error(error: &ParseError) -> Self {
        match classify_parse_error(error) {
            ParseFailure::Transport(error) => {
                error.map_or(Self::TransportError, Self::from_io_error)
            }
            ParseFailure::SizeLimit => Self::SizeLimitExceeded,
            ParseFailure::ParserLimit => Self::ParserLimitExceeded,
            ParseFailure::Allocation => Self::InternalError,
            ParseFailure::InvalidNamespace => Self::InvalidNamespace,
            ParseFailure::BadNamespacePrefix => Self::BadNamespacePrefix,
            ParseFailure::InvalidXml => Self::InvalidXml,
            ParseFailure::NotWellFormed => Self::NotWellFormed,
            ParseFailure::RestrictedXml => Self::RestrictedXml,
            ParseFailure::UnsupportedEncoding => Self::UnsupportedEncoding,
            ParseFailure::Other => Self::ParserError,
        }
    }

    pub(super) fn stream_condition(self) -> Option<StreamErrorCondition> {
        match self {
            Self::SystemShutdown => Some(StreamErrorCondition::SystemShutdown),
            Self::UnsupportedInput => Some(StreamErrorCondition::NotAuthorized),
            Self::SizeLimitExceeded => Some(StreamErrorCondition::PolicyViolation),
            Self::EstablishmentTimeout | Self::AuthenticationTimeout | Self::BindingTimeout => {
                Some(StreamErrorCondition::PolicyViolation)
            }
            Self::ParserLimitExceeded => Some(StreamErrorCondition::PolicyViolation),
            Self::ParserError | Self::InvalidLanguage | Self::InvalidTo => {
                Some(StreamErrorCondition::BadFormat)
            }
            Self::HostUnknown => Some(StreamErrorCondition::HostUnknown),
            Self::UnsupportedVersion => Some(StreamErrorCondition::UnsupportedVersion),
            Self::InvalidNamespace => Some(StreamErrorCondition::InvalidNamespace),
            Self::BadNamespacePrefix => Some(StreamErrorCondition::BadNamespacePrefix),
            Self::InvalidFrom => Some(StreamErrorCondition::InvalidFrom),
            Self::InvalidXml => Some(StreamErrorCondition::InvalidXml),
            Self::NotWellFormed => Some(StreamErrorCondition::NotWellFormed),
            Self::RestrictedXml => Some(StreamErrorCondition::RestrictedXml),
            Self::UnsupportedEncoding => Some(StreamErrorCondition::UnsupportedEncoding),
            Self::AuthenticationAttemptsExceeded => Some(StreamErrorCondition::PolicyViolation),
            Self::NoAuthenticationMechanism => Some(StreamErrorCondition::PolicyViolation),
            Self::ChannelBindingReused => Some(StreamErrorCondition::PolicyViolation),
            Self::BindingAttemptsExceeded => Some(StreamErrorCondition::PolicyViolation),
            Self::UnsupportedStanzaType => Some(StreamErrorCondition::UnsupportedStanzaType),
            Self::CertificateInvalid => Some(StreamErrorCondition::Reset),
            Self::AccountDeleted => Some(StreamErrorCondition::NotAuthorized),
            Self::MailboxOverflow => Some(StreamErrorCondition::ResourceConstraint),
            Self::InternalError => Some(StreamErrorCondition::InternalServerError),
            _ => None,
        }
    }

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::StreamEnd => "stream_end",
            Self::PeerError(_) => "peer_stream_error",
            Self::ClosingTimeout => "closing_timeout",
            Self::SystemShutdown => "system_shutdown",
            Self::Eof => "eof",
            Self::UnsupportedInput => "unsupported_input",
            Self::UnsupportedStanzaType => "unsupported_stanza_type",
            Self::SizeLimitExceeded => "size_limit_exceeded",
            Self::ParserLimitExceeded => "parser_limit_exceeded",
            Self::ParserError => "parser_error",
            Self::HostUnknown => "host_unknown",
            Self::InvalidTo => "invalid_to",
            Self::UnsupportedVersion => "unsupported_version",
            Self::InvalidNamespace => "invalid_namespace",
            Self::BadNamespacePrefix => "bad_namespace_prefix",
            Self::InvalidFrom => "invalid_from",
            Self::InvalidLanguage => "invalid_language",
            Self::InvalidXml => "invalid_xml",
            Self::NotWellFormed => "not_well_formed",
            Self::RestrictedXml => "restricted_xml",
            Self::UnsupportedEncoding => "unsupported_encoding",
            Self::StartTlsRejected => "starttls_rejected",
            Self::TlsFailure => "tls_failure",
            Self::CertificateInvalid => "certificate_invalid",
            Self::NoAuthenticationMechanism => "no_authentication_mechanism",
            Self::AuthenticationTimeout => "authentication_timeout",
            Self::BindingTimeout => "binding_timeout",
            Self::BindingAttemptsExceeded => "binding_attempts_exceeded",
            Self::EstablishmentTimeout => "establishment_timeout",
            Self::AuthenticationAttemptsExceeded => "authentication_attempts_exceeded",
            Self::ChannelBindingReused => "channel_binding_reused",
            Self::AccountDeleted => "account_deleted",
            Self::MailboxOverflow => "mailbox_overflow",
            Self::InternalError => "internal_error",
            Self::TransportError => "transport_error",
            Self::StalledWrite => "stalled_write",
        }
    }
}

impl From<RetireCause> for CloseOutcome {
    fn from(cause: RetireCause) -> Self {
        match cause {
            RetireCause::MailboxOverflow => Self::MailboxOverflow,
            RetireCause::Evicted | RetireCause::RouterStopped => Self::InternalError,
            RetireCause::AccountDeleted => Self::AccountDeleted,
        }
    }
}

/// Arena, handle, builder and JID failures are server faults, never client errors.
impl From<HandleError> for CloseOutcome {
    fn from(_: HandleError) -> Self {
        Self::InternalError
    }
}

impl From<ArenaError> for CloseOutcome {
    fn from(_: ArenaError) -> Self {
        Self::InternalError
    }
}

impl From<BuildError> for CloseOutcome {
    fn from(_: BuildError) -> Self {
        Self::InternalError
    }
}

impl From<JidError> for CloseOutcome {
    fn from(_: JidError) -> Self {
        Self::InternalError
    }
}

impl From<AccountKeyError> for CloseOutcome {
    fn from(_: AccountKeyError) -> Self {
        Self::InternalError
    }
}

impl From<StageFailure> for CloseOutcome {
    fn from(_: StageFailure) -> Self {
        Self::InternalError
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metric_indexes_follow_all_and_names_are_unique() {
        let mut names = std::collections::HashSet::new();
        for (index, outcome) in CloseOutcome::ALL.into_iter().enumerate() {
            assert_eq!(outcome.index(), index);
            assert!(names.insert(outcome.as_str()));
            assert_ne!(outcome.as_str(), "cancelled");
        }
        assert_eq!(
            CloseOutcome::PeerError(StreamErrorCondition::PolicyViolation).index(),
            1
        );
    }

    #[test]
    fn absent_authentication_mechanism_is_policy_violation_and_has_a_distinct_name() {
        assert_eq!(
            CloseOutcome::NoAuthenticationMechanism.stream_condition(),
            Some(StreamErrorCondition::PolicyViolation)
        );
        assert_eq!(
            CloseOutcome::NoAuthenticationMechanism.as_str(),
            "no_authentication_mechanism"
        );
        assert!(!CloseOutcome::NoAuthenticationMechanism.is_phase_timeout());
    }

    #[test]
    fn exporter_reuse_is_policy_violation_and_has_a_distinct_name() {
        assert_eq!(
            CloseOutcome::ChannelBindingReused.stream_condition(),
            Some(StreamErrorCondition::PolicyViolation)
        );
        assert_eq!(
            CloseOutcome::ChannelBindingReused.as_str(),
            "channel_binding_reused"
        );
        assert!(!CloseOutcome::ChannelBindingReused.is_phase_timeout());
    }

    #[test]
    fn retirement_causes_preserve_policy_deletion_and_fault_outcomes() {
        for (cause, outcome, condition, name) in [
            (
                RetireCause::MailboxOverflow,
                CloseOutcome::MailboxOverflow,
                StreamErrorCondition::ResourceConstraint,
                "mailbox_overflow",
            ),
            (
                RetireCause::Evicted,
                CloseOutcome::InternalError,
                StreamErrorCondition::InternalServerError,
                "internal_error",
            ),
            (
                RetireCause::RouterStopped,
                CloseOutcome::InternalError,
                StreamErrorCondition::InternalServerError,
                "internal_error",
            ),
            (
                RetireCause::AccountDeleted,
                CloseOutcome::AccountDeleted,
                StreamErrorCondition::NotAuthorized,
                "account_deleted",
            ),
        ] {
            assert_eq!(CloseOutcome::from(cause), outcome);
            assert_eq!(outcome.stream_condition(), Some(condition));
            assert_eq!(outcome.as_str(), name);
            assert!(!outcome.is_phase_timeout());
        }
        assert_eq!(
            CloseOutcome::MailboxOverflow
                .stream_condition()
                .map(crate::xml_stream::stream_error_xml)
                .as_deref(),
            Some(
                "<stream:error><resource-constraint xmlns='urn:ietf:params:xml:ns:xmpp-streams'/></stream:error></stream:stream>"
            )
        );
    }

    #[test]
    fn parse_errors_preserve_distinct_close_categories() {
        for (error, outcome) in [
            (ParseError::NotWellFormed, CloseOutcome::NotWellFormed),
            (
                ParseError::UnboundNamespacePrefix,
                CloseOutcome::NotWellFormed,
            ),
            (ParseError::RestrictedXml, CloseOutcome::RestrictedXml),
            (
                ParseError::UnsupportedEncoding,
                CloseOutcome::UnsupportedEncoding,
            ),
            (
                ParseError::SizeLimitExceeded { limit: 1 },
                CloseOutcome::SizeLimitExceeded,
            ),
            (ParseError::InvalidNamespace, CloseOutcome::InvalidNamespace),
            (
                ParseError::BadNamespacePrefix,
                CloseOutcome::BadNamespacePrefix,
            ),
            (ParseError::InvalidXml, CloseOutcome::InvalidXml),
            (ParseError::UnexpectedEvent, CloseOutcome::ParserError),
            (ParseError::UnexpectedEof, CloseOutcome::ParserError),
            (
                ParseError::TooManyAttributes,
                CloseOutcome::ParserLimitExceeded,
            ),
            (
                ParseError::Build(BuildError::InvalidText),
                CloseOutcome::ParserError,
            ),
            (
                ParseError::Build(BuildError::TreeLimitExceeded),
                CloseOutcome::ParserLimitExceeded,
            ),
            (
                ParseError::Build(BuildError::Allocation(ArenaError::ArenaLimitExceeded)),
                CloseOutcome::ParserLimitExceeded,
            ),
            (
                ParseError::Build(BuildError::Allocation(ArenaError::Allocation(
                    lonewolf_util::arena::AllocationError::Exhausted,
                ))),
                CloseOutcome::InternalError,
            ),
            (
                ParseError::from(quick_xml::Error::from(std::io::Error::other("transport"))),
                CloseOutcome::TransportError,
            ),
            (
                ParseError::from(quick_xml::Error::from(std::io::Error::from(
                    std::io::ErrorKind::TimedOut,
                ))),
                CloseOutcome::TransportError,
            ),
            (
                ParseError::from(quick_xml::Error::Namespace(
                    quick_xml::name::NamespaceError::UnknownPrefix("p".to_owned()),
                )),
                CloseOutcome::NotWellFormed,
            ),
            (
                ParseError::from(quick_xml::Error::Namespace(
                    quick_xml::name::NamespaceError::InvalidXmlPrefixBind("urn:bad".to_owned()),
                )),
                CloseOutcome::NotWellFormed,
            ),
            (
                ParseError::from(quick_xml::Error::Namespace(
                    quick_xml::name::NamespaceError::InvalidXmlnsPrefixBind("urn:bad".to_owned()),
                )),
                CloseOutcome::NotWellFormed,
            ),
            (
                ParseError::from(quick_xml::Error::Namespace(
                    quick_xml::name::NamespaceError::InvalidPrefixForXml("p".to_owned()),
                )),
                CloseOutcome::NotWellFormed,
            ),
            (
                ParseError::from(quick_xml::Error::Namespace(
                    quick_xml::name::NamespaceError::InvalidPrefixForXmlns("p".to_owned()),
                )),
                CloseOutcome::NotWellFormed,
            ),
            (
                ParseError::from(quick_xml::Error::Namespace(
                    quick_xml::name::NamespaceError::TooManyBindings(1),
                )),
                CloseOutcome::ParserLimitExceeded,
            ),
            (
                ParseError::from(quick_xml::Error::Namespace(
                    quick_xml::name::NamespaceError::TooDeeplyNested(1),
                )),
                CloseOutcome::ParserLimitExceeded,
            ),
            (ParseError::ParserFailed, CloseOutcome::ParserError),
        ] {
            assert_eq!(CloseOutcome::from_parse_error(&error), outcome, "{error:?}");
        }
    }

    #[test]
    fn negotiation_timeouts_keep_distinct_log_names_and_share_policy_violation() {
        for (outcome, name) in [
            (CloseOutcome::EstablishmentTimeout, "establishment_timeout"),
            (
                CloseOutcome::AuthenticationTimeout,
                "authentication_timeout",
            ),
            (CloseOutcome::BindingTimeout, "binding_timeout"),
        ] {
            assert_eq!(
                outcome.stream_condition(),
                Some(StreamErrorCondition::PolicyViolation)
            );
            assert_eq!(outcome.as_str(), name);
        }
    }

    #[test]
    fn bad_namespace_prefix_has_a_distinct_stream_condition_and_name() {
        assert_eq!(
            CloseOutcome::BadNamespacePrefix.stream_condition(),
            Some(StreamErrorCondition::BadNamespacePrefix)
        );
        assert_eq!(
            CloseOutcome::BadNamespacePrefix.as_str(),
            "bad_namespace_prefix"
        );
    }

    #[test]
    fn parser_limit_outcome_is_policy_violation_and_has_a_distinct_name() {
        assert_eq!(
            CloseOutcome::ParserLimitExceeded.stream_condition(),
            Some(StreamErrorCondition::PolicyViolation)
        );
        assert_eq!(
            CloseOutcome::ParserLimitExceeded.as_str(),
            "parser_limit_exceeded"
        );
    }
}
