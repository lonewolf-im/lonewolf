// SPDX-License-Identifier: Apache-2.0

//! Framing for stored records: each field is a tag byte, a big-endian length of two bytes, and the value.

/// A record that its codec did not write.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RecordError;

/// Yields each tag with its value in record order, and an error for a value that the record cuts short.
pub(crate) fn framed(
    bytes: &[u8],
) -> impl Iterator<Item = Result<(u8, &[u8]), RecordError>> + Clone {
    let mut rest = Some(bytes);
    std::iter::from_fn(move || {
        let (&tag, after) = rest?.split_first()?;
        let field = after.split_first_chunk::<2>().and_then(|(length, after)| {
            after.split_at_checked(usize::from(u16::from_be_bytes(*length)))
        });
        rest = field.map(|(_, after)| after);
        Some(field.map(|(value, _)| (tag, value)).ok_or(RecordError))
    })
}

/// A value too long for its length also makes the record longer than storage accepts, so it is never stored.
pub(crate) fn field(out: &mut Vec<u8>, tag: u8, value: &[u8]) {
    let length = u16::try_from(value.len()).unwrap_or(u16::MAX);
    out.push(tag);
    out.extend_from_slice(&length.to_be_bytes());
    out.extend_from_slice(value);
}

/// The bytes that [`field`] writes for a value of `length` bytes.
pub(crate) const fn field_len(length: usize) -> usize {
    3 + length
}

pub(crate) fn utf8(value: &[u8]) -> Result<&str, RecordError> {
    std::str::from_utf8(value).map_err(|_| RecordError)
}
