// SPDX-License-Identifier: Apache-2.0

//! Reads and writes the date and time format of XEP-0082.

use std::io::Write;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

use crate::delivery::DeliveryError;

/// The length of a UTC date and time with whole seconds: `YYYY-MM-DDThh:mm:ssZ`.
pub(crate) const STAMP_BYTES: usize = 20;
/// The length of a UTC date and time with milliseconds: `YYYY-MM-DDThh:mm:ss.sssZ`.
pub(crate) const MILLIS_STAMP_BYTES: usize = 24;

/// None for a malformed timestamp or a time the platform clock cannot hold.
pub(crate) fn timestamp(value: &str) -> Option<SystemTime> {
    let time = OffsetDateTime::parse(value, &Rfc3339).ok()?;
    let seconds = time.unix_timestamp();
    let whole = match u64::try_from(seconds) {
        Ok(after) => UNIX_EPOCH.checked_add(Duration::from_secs(after)),
        Err(_) => UNIX_EPOCH.checked_sub(Duration::from_secs(seconds.unsigned_abs())),
    };
    whole?.checked_add(Duration::from_nanos(time.nanosecond().into()))
}

pub(crate) fn stamp(time: SystemTime, into: &mut [u8; STAMP_BYTES]) -> Result<&str, DeliveryError> {
    let seconds = match time.duration_since(UNIX_EPOCH) {
        Ok(after) => i64::try_from(after.as_secs()),
        Err(before) => i64::try_from(before.duration().as_secs()).map(|seconds| -seconds),
    }
    .map_err(|_| DeliveryError)?;
    let written = write_seconds(seconds, into)?;
    std::str::from_utf8(&into[..written]).map_err(|_| DeliveryError)
}

/// Writes a number of milliseconds since the Unix epoch, always with three digits for the milliseconds.
pub(crate) fn stamp_millis(
    unix_ms: u64,
    into: &mut [u8; MILLIS_STAMP_BYTES],
) -> Result<&str, DeliveryError> {
    let seconds = i64::try_from(unix_ms / 1_000).map_err(|_| DeliveryError)?;
    let written = write_seconds(seconds, into)?;
    let mut fraction = into.get_mut(written - 1..).ok_or(DeliveryError)?;
    write!(fraction, ".{:03}Z", unix_ms % 1_000).map_err(|_| DeliveryError)?;
    std::str::from_utf8(into).map_err(|_| DeliveryError)
}

fn write_seconds(seconds: i64, into: &mut [u8]) -> Result<usize, DeliveryError> {
    OffsetDateTime::from_unix_timestamp(seconds)
        .map_err(|_| DeliveryError)?
        .format_into(&mut &mut *into, &Rfc3339)
        .map_err(|_| DeliveryError)
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, UNIX_EPOCH};

    use super::{MILLIS_STAMP_BYTES, STAMP_BYTES, stamp, stamp_millis, timestamp};

    #[test]
    fn a_written_time_reads_back() {
        for (millis, seconds, fraction) in [
            (0, "1970-01-01T00:00:00Z", "1970-01-01T00:00:00.000Z"),
            (999, "1970-01-01T00:00:00Z", "1970-01-01T00:00:00.999Z"),
            (
                1_278_803_305_070,
                "2010-07-10T23:08:25Z",
                "2010-07-10T23:08:25.070Z",
            ),
            (
                253_402_300_799_999,
                "9999-12-31T23:59:59Z",
                "9999-12-31T23:59:59.999Z",
            ),
        ] {
            let time = UNIX_EPOCH + Duration::from_millis(millis);
            let whole = UNIX_EPOCH + Duration::from_secs(millis / 1_000);
            assert_eq!(stamp(time, &mut [0; STAMP_BYTES]).ok(), Some(seconds));
            assert_eq!(timestamp(seconds), Some(whole));
            let mut written = [0; MILLIS_STAMP_BYTES];
            assert_eq!(stamp_millis(millis, &mut written).ok(), Some(fraction));
            assert_eq!(timestamp(fraction), Some(time));
        }
    }

    #[test]
    fn a_year_with_five_digits_has_no_stamp() {
        let millis = 253_402_300_800_000;
        let time = UNIX_EPOCH + Duration::from_millis(millis);
        assert!(stamp(time, &mut [0; STAMP_BYTES]).is_err());
        for millis in [millis, u64::MAX] {
            assert!(stamp_millis(millis, &mut [0; MILLIS_STAMP_BYTES]).is_err());
        }
    }

    #[test]
    fn an_offset_and_a_fraction_name_the_same_moment_as_utc() {
        let utc = timestamp("2010-07-10T23:08:25.250Z");
        assert!(utc.is_some());
        for same in [
            "2010-07-11T01:08:25.250+02:00",
            "2010-07-10T17:38:25.25-05:30",
        ] {
            assert_eq!(timestamp(same), utc, "{same}");
        }
    }

    #[test]
    fn a_malformed_time_is_refused() {
        for malformed in [
            "",
            "now",
            "2010-07-10",
            "2010-07-10T23:08:25",
            "2010-13-10T23:08:25Z",
            "2010-07-10T23:08:25Z ",
        ] {
            assert_eq!(timestamp(malformed), None, "{malformed:?}");
        }
    }
}
