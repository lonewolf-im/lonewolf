// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::fmt::{self, Write};
use std::hash::{Hash, Hasher};
use std::net::Ipv6Addr;
use std::num::NonZeroU16;

use icu_properties::props::{
    CanonicalCombiningClass, ChangesWhenNfkcCasefolded, DefaultIgnorableCodePoint, GeneralCategory,
    GeneralCategoryGroup, HangulSyllableType, JoiningType, Script,
};
use icu_properties::{CodePointMapData, CodePointSetData};
use idna::uts46::{
    AsciiDenyList, ErrorPolicy, Hyphens, ProcessingSuccess, Uts46, verify_dns_length,
};
use lonewolf_util::arena::{Arena, ArenaError, ArenaRead, ChunkAllocator, Handle, HandleError};
use precis_profiles::precis_core::Error as PrecisError;
use precis_profiles::precis_core::profile::Rules;
use precis_profiles::{OpaqueString, UsernameCaseMapped};
use unicode_normalization::{IsNormalized, is_nfkc_quick};

/// Maximum UTF-8 bytes in a component after normalization.
pub const MAX_PART_LEN: usize = 1023;
pub const MAX_JID_LEN: usize = 3 * MAX_PART_LEN + 2;

// NFC combines at most four scalars. Each input scalar uses at most four UTF-8 bytes.
const MAX_INPUT_PART_LEN: usize = 16 * MAX_PART_LEN;

/// Stores normalized text without retaining its arena.
/// Resourceparts remain case-sensitive; localpart escaping is not automatic.
/// Unicode preparation can allocate temporary heap buffers.
#[derive(Clone, Copy)]
pub struct Jid {
    text: Handle<str>,
    text_len: u16,
    localpart_end: Option<NonZeroU16>,
    resourcepart_start: Option<NonZeroU16>,
}

/// ```compile_fail
/// use lonewolf_util::arena::{Arena, ArenaConfig};
/// use lonewolf_xmpp::jid::Jid;
///
/// let text = {
///     let mut arena = Arena::try_new(ArenaConfig::default()).unwrap();
///     let jid = Jid::parse_in("example.com", &mut arena).unwrap();
///     jid.resolve(&arena).unwrap().as_str()
/// };
/// println!("{text}");
/// ```
#[derive(Clone, Copy)]
pub struct JidRef<'arena> {
    text: &'arena str,
    localpart_end: Option<NonZeroU16>,
    resourcepart_start: Option<NonZeroU16>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum JidPart {
    Localpart,
    Domainpart,
    Resourcepart,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum JidError {
    EmptyPart(JidPart),
    PartTooLong(JidPart),
    InvalidPart(JidPart),
    /// Covers arena allocation only, not temporary Unicode buffers.
    AllocationFailed(ArenaError),
    AccessFailed(HandleError),
}

impl Jid {
    /// Normalizes the address before storing it in `arena`.
    ///
    /// # Errors
    ///
    /// Returns the component errors from [`Self::from_parts_in`], or
    /// [`JidError::AllocationFailed`] if arena allocation fails.
    pub fn parse_in<A: ChunkAllocator>(
        input: &str,
        arena: &mut Arena<A>,
    ) -> Result<Self, JidError> {
        let (bare, resourcepart) = input
            .split_once('/')
            .map_or((input, None), |(bare, resource)| (bare, Some(resource)));
        let (localpart, domainpart) = bare
            .split_once('@')
            .map_or((None, bare), |(local, domain)| (Some(local), domain));
        Self::from_parts_in(localpart, domainpart, resourcepart, arena)
    }

    /// Like [`Self::parse_in`], but keeps the text of a bare address whose localpart is not valid.
    ///
    /// An earlier version may have stored such an address. Use this only to name a stored record.
    ///
    /// # Errors
    ///
    /// Returns the errors from [`Self::parse_in`], also for an invalid localpart if the domainpart is not normalized.
    pub fn parse_stored_in<A: ChunkAllocator>(
        input: &str,
        arena: &mut Arena<A>,
    ) -> Result<Self, JidError> {
        match Self::parse_in(input, arena) {
            Err(error @ JidError::InvalidPart(JidPart::Localpart)) => {
                let (localpart, domainpart) = input.split_once('@').ok_or(error)?;
                let mut ip_buffer = [0; MAX_PART_LEN];
                if prepare_domainpart(domainpart, &mut ip_buffer)? != domainpart {
                    return Err(error);
                }
                Self::from_trusted_parts_in(Some(localpart), domainpart, None, arena)
            }
            parsed => parsed,
        }
    }

    /// Normalizes components without applying localpart escaping.
    ///
    /// # Errors
    ///
    /// Returns [`JidError::EmptyPart`] for an empty supplied component,
    /// [`JidError::PartTooLong`] for a component above the input or normalized
    /// byte limit, [`JidError::InvalidPart`] for a rejected component, or
    /// [`JidError::AllocationFailed`] if arena allocation fails.
    pub fn from_parts_in<A: ChunkAllocator>(
        localpart: Option<&str>,
        domainpart: &str,
        resourcepart: Option<&str>,
        arena: &mut Arena<A>,
    ) -> Result<Self, JidError> {
        let localpart = localpart.map(prepare_localpart).transpose()?;
        let mut ip_buffer = [0; MAX_PART_LEN];
        let domainpart = prepare_domainpart(domainpart, &mut ip_buffer)?;
        let resourcepart = resourcepart.map(prepare_resourcepart).transpose()?;
        Self::from_trusted_parts_in(
            localpart.as_deref(),
            &domainpart,
            resourcepart.as_deref(),
            arena,
        )
    }

    /// Reuses components already validated and normalized by this library.
    ///
    /// Skips Unicode preparation; callers must not pass untrusted text.
    ///
    /// # Errors
    ///
    /// Returns [`JidError::EmptyPart`] or [`JidError::PartTooLong`] for invalid
    /// component lengths, [`JidError::InvalidPart`] for address separators in
    /// the localpart or domainpart, or [`JidError::AllocationFailed`] if arena
    /// allocation fails.
    pub fn from_trusted_parts_in<A: ChunkAllocator>(
        localpart: Option<&str>,
        domainpart: &str,
        resourcepart: Option<&str>,
        arena: &mut Arena<A>,
    ) -> Result<Self, JidError> {
        let mut buffer = [0; MAX_JID_LEN];
        compose_parts(localpart, domainpart, resourcepart, &mut buffer)?.clone_in(arena)
    }

    /// # Errors
    ///
    /// Returns [`HandleError::WrongArena`] for a different arena.
    pub fn resolve<'arena>(
        &self,
        arena: &'arena impl ArenaRead,
    ) -> Result<JidRef<'arena>, HandleError> {
        let text = arena.get(self.text)?;
        Ok(JidRef {
            text: &text[..usize::from(self.text_len)],
            localpart_end: self.localpart_end,
            resourcepart_start: self.resourcepart_start,
        })
    }

    pub fn is_bare(&self) -> bool {
        self.resourcepart_start.is_none()
    }

    pub fn is_full(&self) -> bool {
        self.resourcepart_start.is_some()
    }

    /// Reuses existing storage without allocation.
    pub fn bare(&self) -> Self {
        Self {
            text_len: self
                .resourcepart_start
                .map_or(self.text_len, |start| start.get() - 1),
            resourcepart_start: None,
            ..*self
        }
    }

    /// Normalizes the resourcepart and stores a new JID in the source arena.
    ///
    /// # Errors
    ///
    /// Returns [`JidError::AccessFailed`] for a different arena, a component
    /// error for an invalid resourcepart, or [`JidError::AllocationFailed`] if
    /// arena allocation fails.
    pub fn with_resource_in<A: ChunkAllocator>(
        &self,
        resourcepart: &str,
        arena: &mut Arena<A>,
    ) -> Result<Self, JidError> {
        let resourcepart = prepare_resourcepart(resourcepart)?;
        let current = self.resolve(arena).map_err(JidError::AccessFailed)?;
        let mut buffer = [0; MAX_JID_LEN];
        compose_parts(
            current.localpart(),
            current.domainpart(),
            Some(&resourcepart),
            &mut buffer,
        )?
        .clone_in(arena)
    }
}

impl<'arena> JidRef<'arena> {
    pub fn localpart(&self) -> Option<&'arena str> {
        self.localpart_end
            .map(|end| &self.text[..usize::from(end.get())])
    }

    pub fn domainpart(&self) -> &'arena str {
        let start = self
            .localpart_end
            .map_or(0, |end| usize::from(end.get()) + 1);
        &self.text[start..self.bare_len()]
    }

    pub fn resourcepart(&self) -> Option<&'arena str> {
        self.resourcepart_start
            .map(|start| &self.text[usize::from(start.get())..])
    }

    pub fn as_str(&self) -> &'arena str {
        self.text
    }

    pub fn is_bare(&self) -> bool {
        self.resourcepart_start.is_none()
    }

    pub fn is_full(&self) -> bool {
        self.resourcepart_start.is_some()
    }

    /// Reuses existing storage without allocation.
    pub fn bare(&self) -> Self {
        Self {
            text: &self.text[..self.bare_len()],
            localpart_end: self.localpart_end,
            resourcepart_start: None,
        }
    }

    /// Normalizes the resourcepart and copies the JID into `arena`.
    ///
    /// The destination can differ from the source arena.
    ///
    /// # Errors
    ///
    /// Returns a component error for an invalid resourcepart or
    /// [`JidError::AllocationFailed`] if arena allocation fails.
    pub fn with_resource_in<A: ChunkAllocator>(
        &self,
        resourcepart: &str,
        arena: &mut Arena<A>,
    ) -> Result<Jid, JidError> {
        let resourcepart = prepare_resourcepart(resourcepart)?;
        Jid::from_trusted_parts_in(
            self.localpart(),
            self.domainpart(),
            Some(&resourcepart),
            arena,
        )
    }

    /// Copies normalized text without repeating Unicode preparation.
    ///
    /// # Errors
    ///
    /// Returns only [`JidError::AllocationFailed`] if arena allocation fails.
    pub fn clone_in<A: ChunkAllocator>(&self, arena: &mut Arena<A>) -> Result<Jid, JidError> {
        Ok(Jid {
            text: arena
                .try_alloc_str(self.text)
                .map_err(JidError::AllocationFailed)?,
            text_len: self.text.len() as u16,
            localpart_end: self.localpart_end,
            resourcepart_start: self.resourcepart_start,
        })
    }

    fn bare_len(&self) -> usize {
        self.resourcepart_start
            .map_or(self.text.len(), |start| usize::from(start.get()) - 1)
    }
}

// Omits address text to prevent disclosure in logs.
impl fmt::Debug for Jid {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("Jid").finish_non_exhaustive()
    }
}

// Omits address text to prevent disclosure in logs.
impl fmt::Debug for JidRef<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("JidRef").finish_non_exhaustive()
    }
}

impl fmt::Display for JidRef<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.text)
    }
}

impl PartialEq for JidRef<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.text == other.text
    }
}

impl Eq for JidRef<'_> {}

impl Hash for JidRef<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.text.hash(state);
    }
}

impl fmt::Display for JidError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (part, message) = match self {
            Self::EmptyPart(part) => (part, "must not be empty"),
            Self::PartTooLong(part) => (part, "exceeds the byte limit"),
            Self::InvalidPart(part) => (part, "is invalid"),
            Self::AllocationFailed(error) => {
                return write!(formatter, "JID arena allocation failed: {error}");
            }
            Self::AccessFailed(error) => {
                return write!(formatter, "JID arena access failed: {error}");
            }
        };
        let name = match part {
            JidPart::Localpart => "localpart",
            JidPart::Domainpart => "domainpart",
            JidPart::Resourcepart => "resourcepart",
        };
        write!(formatter, "{name} {message}")
    }
}

impl std::error::Error for JidError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::AllocationFailed(error) => Some(error),
            Self::AccessFailed(error) => Some(error),
            _ => None,
        }
    }
}

fn compose_parts<'buffer>(
    localpart: Option<&str>,
    domainpart: &str,
    resourcepart: Option<&str>,
    buffer: &'buffer mut [u8; MAX_JID_LEN],
) -> Result<JidRef<'buffer>, JidError> {
    if let Some(localpart) = localpart {
        check_length(localpart, JidPart::Localpart)?;
        if localpart.contains(['@', '/']) {
            return Err(JidError::InvalidPart(JidPart::Localpart));
        }
    }
    check_length(domainpart, JidPart::Domainpart)?;
    if domainpart.contains(['@', '/']) {
        return Err(JidError::InvalidPart(JidPart::Domainpart));
    }
    if let Some(resourcepart) = resourcepart {
        check_length(resourcepart, JidPart::Resourcepart)?;
    }

    let local_len = localpart.map_or(0, str::len);
    let domain_start = localpart.map_or(0, |s| s.len() + 1);
    let bare_len = domain_start + domainpart.len();
    let total_len = bare_len + resourcepart.map_or(0, |s| s.len() + 1);
    let bytes = &mut buffer[..total_len];
    if let Some(localpart) = localpart {
        bytes[..local_len].copy_from_slice(localpart.as_bytes());
        bytes[local_len] = b'@';
    }
    bytes[domain_start..bare_len].copy_from_slice(domainpart.as_bytes());
    if let Some(resourcepart) = resourcepart {
        bytes[bare_len] = b'/';
        bytes[bare_len + 1..].copy_from_slice(resourcepart.as_bytes());
    }
    let text =
        std::str::from_utf8(bytes).map_err(|_| JidError::InvalidPart(JidPart::Domainpart))?;
    Ok(JidRef {
        text,
        localpart_end: NonZeroU16::new(local_len as u16),
        resourcepart_start: resourcepart.and_then(|_| NonZeroU16::new((bare_len + 1) as u16)),
    })
}

fn check_length(text: &str, part: JidPart) -> Result<(), JidError> {
    if text.is_empty() {
        Err(JidError::EmptyPart(part))
    } else if text.len() > MAX_PART_LEN {
        Err(JidError::PartTooLong(part))
    } else {
        Ok(())
    }
}

fn prepare_localpart(input: &str) -> Result<Cow<'_, str>, JidError> {
    check_input_length(input, JidPart::Localpart)?;
    let output = enforce_localpart(input).map_err(|_| JidError::InvalidPart(JidPart::Localpart))?;
    if output.contains(['"', '&', '\'', '/', ':', '<', '>', '@']) {
        return Err(JidError::InvalidPart(JidPart::Localpart));
    }
    check_length(&output, JidPart::Localpart)?;
    if output != input && !is_stable(&output, enforce_localpart) {
        return Err(JidError::InvalidPart(JidPart::Localpart));
    }
    Ok(output)
}

fn enforce_localpart(input: &str) -> Result<Cow<'_, str>, PrecisError> {
    let profile = UsernameCaseMapped::new();
    profile
        .width_mapping_rule(input)
        .and_then(|text| check_class(text, StringClass::Identifier))
        .and_then(|text| profile.case_mapping_rule(text))
        .and_then(|text| profile.normalization_rule(text))
        .and_then(|text| profile.directionality_rule(text))
}

fn prepare_resourcepart(input: &str) -> Result<Cow<'_, str>, JidError> {
    check_input_length(input, JidPart::Resourcepart)?;
    let output =
        enforce_resourcepart(input).map_err(|_| JidError::InvalidPart(JidPart::Resourcepart))?;
    check_length(&output, JidPart::Resourcepart)?;
    if output != input && !is_stable(&output, enforce_resourcepart) {
        return Err(JidError::InvalidPart(JidPart::Resourcepart));
    }
    Ok(output)
}

fn enforce_resourcepart(input: &str) -> Result<Cow<'_, str>, PrecisError> {
    let profile = OpaqueString::new();
    check_class(Cow::Borrowed(input), StringClass::Freeform)
        .and_then(|text| profile.additional_mapping_rule(text))
        .and_then(|text| profile.normalization_rule(text))
}

/// Tells whether prepared text prepares to itself, which RFC 8264, section 7, does not guarantee.
///
/// Addresses are compared, stored and sent in their prepared form, so that form must itself be valid.
fn is_stable<'a>(
    prepared: &'a str,
    enforce: impl FnOnce(&'a str) -> Result<Cow<'a, str>, PrecisError>,
) -> bool {
    enforce(prepared).is_ok_and(|again| again == prepared)
}

/// Normalizes a domainpart as JID parsing does, borrowing the input when it is already canonical.
///
/// # Errors
///
/// Returns [`JidError::EmptyPart`], [`JidError::PartTooLong`], or
/// [`JidError::InvalidPart`] when the input is not a valid domainpart.
pub fn normalize_domainpart<'input>(
    input: &'input str,
    ip_buffer: &'input mut [u8; MAX_PART_LEN],
) -> Result<Cow<'input, str>, JidError> {
    prepare_domainpart(input, ip_buffer)
}

/// Normalizes a resourcepart as JID parsing does, borrowing the input when it is already canonical.
///
/// # Errors
///
/// Returns [`JidError::EmptyPart`], [`JidError::PartTooLong`], or
/// [`JidError::InvalidPart`] when the input is not a valid resourcepart.
pub fn normalize_resourcepart(input: &str) -> Result<Cow<'_, str>, JidError> {
    prepare_resourcepart(input)
}

fn prepare_domainpart<'input>(
    input: &'input str,
    ip_buffer: &'input mut [u8; MAX_PART_LEN],
) -> Result<Cow<'input, str>, JidError> {
    let input = input
        .strip_suffix(['.', '\u{3002}', '\u{ff0e}', '\u{ff61}'])
        .unwrap_or(input);
    check_input_length(input, JidPart::Domainpart)?;
    if input.contains(['@', '/']) {
        return Err(JidError::InvalidPart(JidPart::Domainpart));
    }
    if input.starts_with('[') {
        return ip_literal(input, ip_buffer).map(Cow::Borrowed);
    }

    let mapped = if input.contains(['\u{3002}', '\u{ff0e}', '\u{ff61}']) {
        Cow::Owned(input.replace(['\u{3002}', '\u{ff0e}', '\u{ff61}'], "."))
    } else {
        Cow::Borrowed(input)
    };
    let mapped = if mapped.is_ascii() {
        mapped
    } else {
        let profile = UsernameCaseMapped::new();
        profile
            .width_mapping_rule(mapped)
            .and_then(|text| profile.normalization_rule(text))
            .map_err(|_| JidError::InvalidPart(JidPart::Domainpart))?
    };
    // Reject other UTS #46 mappings before they erase disallowed input.
    if !mapped.chars().all(|c| {
        c == '.'
            || valid_idna_character(c)
            || (c.is_uppercase() && c.to_lowercase().all(valid_idna_character))
    }) {
        return Err(JidError::InvalidPart(JidPart::Domainpart));
    }

    let mut unicode = String::new();
    let mut ascii = String::new();
    let output = match Uts46::new()
        .process(
            mapped.as_bytes(),
            AsciiDenyList::STD3,
            Hyphens::Check,
            ErrorPolicy::FailFast,
            |_, _, _| true,
            &mut unicode,
            Some(&mut ascii),
        )
        .map_err(|_| JidError::InvalidPart(JidPart::Domainpart))?
    {
        ProcessingSuccess::Passthrough => mapped,
        ProcessingSuccess::WroteToSink => Cow::Owned(unicode),
    };
    check_length(&output, JidPart::Domainpart)?;
    let dns_name = if ascii.is_empty() {
        output.as_ref()
    } else {
        &ascii
    };
    if !verify_dns_length(dns_name, false) || !output.split('.').all(valid_idna_label) {
        return Err(JidError::InvalidPart(JidPart::Domainpart));
    }
    Ok(output)
}

fn ip_literal<'buffer>(
    input: &str,
    buffer: &'buffer mut [u8; MAX_PART_LEN],
) -> Result<&'buffer str, JidError> {
    let inner = input
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .ok_or(JidError::InvalidPart(JidPart::Domainpart))?;
    let address: Ipv6Addr = inner
        .parse()
        .map_err(|_| JidError::InvalidPart(JidPart::Domainpart))?;
    let mut writer = SliceWriter { buffer, length: 0 };
    write!(writer, "[{address}]").map_err(|_| JidError::PartTooLong(JidPart::Domainpart))?;
    let length = writer.length;
    std::str::from_utf8(&buffer[..length]).map_err(|_| JidError::InvalidPart(JidPart::Domainpart))
}

#[derive(Clone, Copy)]
enum StringClass {
    Identifier,
    Freeform,
}

// The classes in `precis_core` accept only the characters of Unicode 6.3.
fn check_class(text: Cow<'_, str>, class: StringClass) -> Result<Cow<'_, str>, PrecisError> {
    if text.chars().all(|c| valid_precis_character(c, class)) && valid_context(&text) {
        Ok(text)
    } else {
        Err(PrecisError::Invalid)
    }
}

/// Derives the validity of a character as RFC 8264, section 8, describes.
fn valid_precis_character(c: char, class: StringClass) -> bool {
    if c.is_ascii() {
        return c.is_ascii_graphic() || (c == ' ' && matches!(class, StringClass::Freeform));
    }
    if let Some(valid) = exception(c) {
        return valid;
    }
    let category = CodePointMapData::<GeneralCategory>::new().get(c);
    let in_class = match class {
        StringClass::Identifier => {
            LETTER_DIGITS.contains(category) && !has_compatibility_mapping(c)
        }
        StringClass::Freeform => !FREEFORM_DISALLOWED.contains(category),
    };
    in_class
        && !is_old_hangul_jamo(c)
        && !CodePointSetData::new::<DefaultIgnorableCodePoint>().contains(c)
}

// UTS #46 alone permits symbols and omits CONTEXTO checks required by RFC 5892.
fn valid_idna_label(label: &str) -> bool {
    label.chars().all(valid_idna_character) && valid_context(label)
}

fn valid_idna_character(c: char) -> bool {
    match c {
        'a'..='z' | '0'..='9' | '-' => return true,
        '\u{20d0}'..='\u{20ff}' | '\u{1d100}'..='\u{1d24f}' => return false,
        _ => {}
    }
    if let Some(valid) = exception(c) {
        return valid;
    }
    LETTER_DIGITS.contains(CodePointMapData::<GeneralCategory>::new().get(c))
        && !is_old_hangul_jamo(c)
        && !CodePointSetData::new::<ChangesWhenNfkcCasefolded>().contains(c)
}

const LETTER_DIGITS: GeneralCategoryGroup = GeneralCategoryGroup::LowercaseLetter
    .union(GeneralCategoryGroup::UppercaseLetter)
    .union(GeneralCategoryGroup::OtherLetter)
    .union(GeneralCategoryGroup::DecimalNumber)
    .union(GeneralCategoryGroup::ModifierLetter)
    .union(GeneralCategoryGroup::NonspacingMark)
    .union(GeneralCategoryGroup::SpacingMark);

const FREEFORM_DISALLOWED: GeneralCategoryGroup = GeneralCategoryGroup::Other
    .union(GeneralCategoryGroup::LineSeparator)
    .union(GeneralCategoryGroup::ParagraphSeparator);

/// Returns the fixed validity of the characters in RFC 5892, sections 2.6 and 2.8.
///
/// Those that need a contextual rule are valid here, so the caller must also check the context.
fn exception(c: char) -> Option<bool> {
    match c {
        '\u{00df}'
        | '\u{03c2}'
        | '\u{06fd}'
        | '\u{06fe}'
        | '\u{0f0b}'
        | '\u{3007}'
        | '\u{00b7}'
        | '\u{0375}'
        | '\u{05f3}'
        | '\u{05f4}'
        | '\u{0660}'..='\u{0669}'
        | '\u{06f0}'..='\u{06f9}'
        | '\u{30fb}'
        | '\u{200c}'
        | '\u{200d}' => Some(true),
        '\u{0640}'
        | '\u{07fa}'
        | '\u{302e}'
        | '\u{302f}'
        | '\u{3031}'..='\u{3035}'
        | '\u{303b}' => Some(false),
        _ => None,
    }
}

fn has_compatibility_mapping(c: char) -> bool {
    is_nfkc_quick(std::iter::once(c)) == IsNormalized::No
}

fn is_old_hangul_jamo(c: char) -> bool {
    matches!(
        CodePointMapData::<HangulSyllableType>::new().get(c),
        HangulSyllableType::LeadingJamo
            | HangulSyllableType::VowelJamo
            | HangulSyllableType::TrailingJamo
    )
}

/// Checks the contextual rules of RFC 5892, appendix A.
fn valid_context(text: &str) -> bool {
    let scripts = CodePointMapData::<Script>::new();
    let mut katakana_middle_dot = false;
    let mut arabic_indic_digit = false;
    let mut extended_arabic_indic_digit = false;
    for (offset, c) in text.char_indices() {
        let before = || &text[..offset];
        let after = || &text[offset + c.len_utf8()..];
        let valid = match c {
            '\u{00b7}' => before().ends_with('l') && after().starts_with('l'),
            '\u{0375}' => after()
                .chars()
                .next()
                .is_some_and(|next| scripts.get(next) == Script::Greek),
            '\u{05f3}' | '\u{05f4}' => before()
                .chars()
                .next_back()
                .is_some_and(|previous| scripts.get(previous) == Script::Hebrew),
            '\u{200c}' => ends_with_virama(before()) || joins(before(), after()),
            '\u{200d}' => ends_with_virama(before()),
            '\u{30fb}' => {
                katakana_middle_dot = true;
                true
            }
            '\u{0660}'..='\u{0669}' => {
                arabic_indic_digit = true;
                true
            }
            '\u{06f0}'..='\u{06f9}' => {
                extended_arabic_indic_digit = true;
                true
            }
            _ => true,
        };
        if !valid {
            return false;
        }
    }
    !(arabic_indic_digit && extended_arabic_indic_digit)
        && (!katakana_middle_dot
            || text.contains(|c| {
                matches!(
                    scripts.get(c),
                    Script::Hiragana | Script::Katakana | Script::Han
                )
            }))
}

fn ends_with_virama(text: &str) -> bool {
    text.chars().next_back().is_some_and(|c| {
        CodePointMapData::<CanonicalCombiningClass>::new().get(c) == CanonicalCombiningClass::Virama
    })
}

fn joins(before: &str, after: &str) -> bool {
    matches!(
        joining_type(before.chars().rev()),
        Some(JoiningType::LeftJoining | JoiningType::DualJoining)
    ) && matches!(
        joining_type(after.chars()),
        Some(JoiningType::RightJoining | JoiningType::DualJoining)
    )
}

fn joining_type(mut chars: impl Iterator<Item = char>) -> Option<JoiningType> {
    let types = CodePointMapData::<JoiningType>::new();
    chars.find_map(|c| Some(types.get(c)).filter(|found| *found != JoiningType::Transparent))
}

fn check_input_length(input: &str, part: JidPart) -> Result<(), JidError> {
    if input.is_empty() {
        Err(JidError::EmptyPart(part))
    } else if input.len() > MAX_INPUT_PART_LEN {
        Err(JidError::PartTooLong(part))
    } else {
        Ok(())
    }
}

struct SliceWriter<'buffer> {
    buffer: &'buffer mut [u8],
    length: usize,
}

impl Write for SliceWriter<'_> {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        let end = self.length.checked_add(text.len()).ok_or(fmt::Error)?;
        self.buffer
            .get_mut(self.length..end)
            .ok_or(fmt::Error)?
            .copy_from_slice(text.as_bytes());
        self.length = end;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
