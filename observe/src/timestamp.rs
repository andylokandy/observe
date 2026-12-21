// Copyright 2026 andylokandy
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::fmt;
use std::str::FromStr;
use std::time::SystemTime;

use serde::Deserialize;
use serde::Deserializer;
use serde::Serialize;
use serde::Serializer;
use serde::de;

const NANOS_PER_SEC: i128 = 1_000_000_000;
const SECONDS_PER_DAY: i64 = 86_400;

/// Unix timestamp of `0000-01-01T00:00:00Z` in the proleptic Gregorian calendar.
const MIN_SECOND: i64 = -62_167_219_200;
/// Unix timestamp of `9999-12-31T23:59:59Z` in the proleptic Gregorian calendar.
const MAX_SECOND: i64 = 253_402_300_799;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ErrorKind {
    OutOfRange,
    InvalidNanosecond,
    InvalidCalendarDate,
    InvalidFormat(&'static str),
}

/// Error returned when constructing or parsing an out-of-range or malformed [`Timestamp`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimestampError {
    kind: ErrorKind,
}

impl TimestampError {
    const fn out_of_range() -> Self {
        Self {
            kind: ErrorKind::OutOfRange,
        }
    }

    const fn invalid_nanosecond() -> Self {
        Self {
            kind: ErrorKind::InvalidNanosecond,
        }
    }

    const fn invalid_calendar_date() -> Self {
        Self {
            kind: ErrorKind::InvalidCalendarDate,
        }
    }

    const fn invalid_format(msg: &'static str) -> Self {
        Self {
            kind: ErrorKind::InvalidFormat(msg),
        }
    }
}

impl fmt::Display for TimestampError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.kind {
            ErrorKind::OutOfRange => f.write_str(
                "timestamp out of supported 4-digit RFC 3339 UTC range \
                 (0000-01-01T00:00:00Z..=9999-12-31T23:59:59.999999999Z)",
            ),
            ErrorKind::InvalidNanosecond => {
                f.write_str("subsecond nanosecond magnitude must be less than 1_000_000_000")
            }
            ErrorKind::InvalidCalendarDate => {
                f.write_str("invalid proleptic Gregorian calendar date in RFC 3339 timestamp")
            }
            ErrorKind::InvalidFormat(msg) => f.write_str(msg),
        }
    }
}

impl std::error::Error for TimestampError {}

/// Exact nanosecond Unix UTC timestamp covering `0000-01-01T00:00:00Z` through
/// `9999-12-31T23:59:59.999999999Z`.
///
/// Formats as canonical UTC RFC 3339 (`YYYY-MM-DDTHH:MM:SSZ` when sub-second nanoseconds are `0`,
/// or with 1 to 9 fractional digits trimmed of trailing zeros) and parses any valid RFC 3339
/// timestamp with `Z`/`z` or numeric `+HH:MM`/`-HH:MM` UTC offset.
#[derive(Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Timestamp {
    second: i64,
    nanosecond: u32,
}

impl Timestamp {
    /// The Unix epoch (`1970-01-01T00:00:00Z`).
    pub const UNIX_EPOCH: Self = Self {
        second: 0,
        nanosecond: 0,
    };

    /// Minimum representable 4-digit RFC 3339 UTC timestamp (`0000-01-01T00:00:00Z`).
    pub const MIN: Self = Self {
        second: MIN_SECOND,
        nanosecond: 0,
    };

    /// Maximum representable 4-digit RFC 3339 UTC timestamp (`9999-12-31T23:59:59.999999999Z`).
    pub const MAX: Self = Self {
        second: MAX_SECOND,
        nanosecond: 999_999_999,
    };

    /// Captures the current system wall-clock time, clamping fail-open to
    /// `[Timestamp::MIN, Timestamp::MAX]` without panicking.
    pub fn now() -> Self {
        Self::from_system_time(SystemTime::now())
    }

    pub(crate) fn from_system_time(time: SystemTime) -> Self {
        let nanos = match time.duration_since(SystemTime::UNIX_EPOCH) {
            Ok(dur) => i128::from(dur.as_secs()) * NANOS_PER_SEC + i128::from(dur.subsec_nanos()),
            Err(err) => {
                let dur = err.duration();
                -(i128::from(dur.as_secs()) * NANOS_PER_SEC + i128::from(dur.subsec_nanos()))
            }
        };
        let clamped = nanos.clamp(Self::MIN.as_nanosecond(), Self::MAX.as_nanosecond());
        Self {
            second: clamped.div_euclid(NANOS_PER_SEC) as i64,
            nanosecond: clamped.rem_euclid(NANOS_PER_SEC) as u32,
        }
    }

    /// Creates a [`Timestamp`] from signed Unix seconds and signed sub-second nanoseconds
    /// (`-999_999_999..=999_999_999`), normalizing into Euclidean `(second, 0..=999_999_999)`
    /// form and validating `[Timestamp::MIN, Timestamp::MAX]`.
    pub fn new(second: i64, nanosecond: i32) -> Result<Self, TimestampError> {
        if !(-999_999_999..=999_999_999).contains(&nanosecond) {
            return Err(TimestampError::invalid_nanosecond());
        }
        let total_nanos = i128::from(second) * NANOS_PER_SEC + i128::from(nanosecond);
        Self::from_nanosecond(total_nanos)
    }

    /// Creates a [`Timestamp`] from total nanoseconds since [`Timestamp::UNIX_EPOCH`].
    pub fn from_nanosecond(nanos: i128) -> Result<Self, TimestampError> {
        let second_i128 = nanos.div_euclid(NANOS_PER_SEC);
        if !(i128::from(MIN_SECOND)..=i128::from(MAX_SECOND)).contains(&second_i128) {
            return Err(TimestampError::out_of_range());
        }
        Ok(Self {
            second: second_i128 as i64,
            nanosecond: nanos.rem_euclid(NANOS_PER_SEC) as u32,
        })
    }

    /// Returns the floor Unix second component (`0000-01-01T00:00:00Z` is `-62_167_219_200`).
    pub const fn as_second(self) -> i64 {
        self.second
    }

    /// Returns the non-negative sub-second nanosecond component in `0..=999_999_999`.
    pub const fn subsec_nanosecond(self) -> i32 {
        self.nanosecond as i32
    }

    /// Returns total nanoseconds since [`Timestamp::UNIX_EPOCH`].
    pub const fn as_nanosecond(self) -> i128 {
        (self.second as i128) * NANOS_PER_SEC + (self.nanosecond as i128)
    }

    fn format_rfc3339<'a>(&self, buf: &'a mut [u8; 30]) -> &'a str {
        let days = self.second.div_euclid(SECONDS_PER_DAY);
        let sec_of_day = self.second.rem_euclid(SECONDS_PER_DAY) as u32;
        let (year, month, day) = civil_from_days(days);
        let hour = (sec_of_day / 3_600) as u8;
        let rem = sec_of_day % 3_600;
        let minute = (rem / 60) as u8;
        let sec = (rem % 60) as u8;

        buf[0] = b'0' + (year / 1_000) as u8;
        buf[1] = b'0' + ((year / 100) % 10) as u8;
        buf[2] = b'0' + ((year / 10) % 10) as u8;
        buf[3] = b'0' + (year % 10) as u8;
        buf[4] = b'-';
        buf[5] = b'0' + (month / 10);
        buf[6] = b'0' + (month % 10);
        buf[7] = b'-';
        buf[8] = b'0' + (day / 10);
        buf[9] = b'0' + (day % 10);
        buf[10] = b'T';
        buf[11] = b'0' + (hour / 10);
        buf[12] = b'0' + (hour % 10);
        buf[13] = b':';
        buf[14] = b'0' + (minute / 10);
        buf[15] = b'0' + (minute % 10);
        buf[16] = b':';
        buf[17] = b'0' + (sec / 10);
        buf[18] = b'0' + (sec % 10);

        let len = if self.nanosecond == 0 {
            buf[19] = b'Z';
            20
        } else {
            buf[19] = b'.';
            let mut n = self.nanosecond;
            for slot in buf[20..29].iter_mut().rev() {
                *slot = b'0' + (n % 10) as u8;
                n /= 10;
            }
            let mut end = 29;
            while end > 21 && buf[end - 1] == b'0' {
                end -= 1;
            }
            buf[end] = b'Z';
            end + 1
        };

        std::str::from_utf8(&buf[..len]).expect("ASCII RFC 3339 buffer is valid UTF-8")
    }
}

/// Howard Hinnant's `civil_from_days` converting days since `1970-01-01` into `(year, month, day)`
/// in the proleptic Gregorian calendar (`year` in `0..=9999`, `month` in `1..=12`, `day` in
/// `1..=31`).
const fn civil_from_days(days: i64) -> (u16, u8, u8) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + (m <= 2) as i64;
    (year as u16, m as u8, d as u8)
}

/// Howard Hinnant's `days_from_civil` converting a proleptic Gregorian `(year, month, day)` into
/// days since `1970-01-01`.
const fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = year - (month <= 2) as i64;
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400) as u64;
    let m_adj = if month > 2 { month - 3 } else { month + 9 } as u64;
    let doy = (153 * m_adj + 2) / 5 + (day as u64) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + (doe as i64) - 719_468
}

const fn is_leap_year(year: u16) -> bool {
    (year.is_multiple_of(4) && !year.is_multiple_of(100)) || year.is_multiple_of(400)
}

const fn days_in_month(year: u16, month: u8) -> u8 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if is_leap_year(year) => 29,
        2 => 28,
        _ => 0,
    }
}

const fn parse_2_digits(b1: u8, b0: u8) -> Option<u8> {
    if !b1.is_ascii_digit() || !b0.is_ascii_digit() {
        return None;
    }
    Some((b1 - b'0') * 10 + (b0 - b'0'))
}

const fn parse_4_digits(b3: u8, b2: u8, b1: u8, b0: u8) -> Option<u16> {
    if !b3.is_ascii_digit() || !b2.is_ascii_digit() || !b1.is_ascii_digit() || !b0.is_ascii_digit()
    {
        return None;
    }
    Some(
        ((b3 - b'0') as u16) * 1_000
            + ((b2 - b'0') as u16) * 100
            + ((b1 - b'0') as u16) * 10
            + ((b0 - b'0') as u16),
    )
}

impl fmt::Display for Timestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut buf = [0u8; 30];
        f.write_str(self.format_rfc3339(&mut buf))
    }
}

impl fmt::Debug for Timestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

impl FromStr for Timestamp {
    type Err = TimestampError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let bytes = s.as_bytes();
        if bytes.len() < 20 {
            return Err(TimestampError::invalid_format(
                "RFC 3339 timestamp is too short",
            ));
        }
        if bytes[4] != b'-'
            || bytes[7] != b'-'
            || !matches!(bytes[10], b'T' | b't' | b' ')
            || bytes[13] != b':'
            || bytes[16] != b':'
        {
            return Err(TimestampError::invalid_format(
                "invalid RFC 3339 date-time separator",
            ));
        }

        let year = parse_4_digits(bytes[0], bytes[1], bytes[2], bytes[3]).ok_or_else(|| {
            TimestampError::invalid_format("invalid 4-digit year in RFC 3339 timestamp")
        })?;
        let month = parse_2_digits(bytes[5], bytes[6]).ok_or_else(|| {
            TimestampError::invalid_format("invalid 2-digit month in RFC 3339 timestamp")
        })?;
        let day = parse_2_digits(bytes[8], bytes[9]).ok_or_else(|| {
            TimestampError::invalid_format("invalid 2-digit day in RFC 3339 timestamp")
        })?;
        if !(1..=12).contains(&month) || day < 1 || day > days_in_month(year, month) {
            return Err(TimestampError::invalid_calendar_date());
        }

        let hour = parse_2_digits(bytes[11], bytes[12]).ok_or_else(|| {
            TimestampError::invalid_format("invalid 2-digit hour in RFC 3339 timestamp")
        })?;
        let minute = parse_2_digits(bytes[14], bytes[15]).ok_or_else(|| {
            TimestampError::invalid_format("invalid 2-digit minute in RFC 3339 timestamp")
        })?;
        let raw_second = parse_2_digits(bytes[17], bytes[18]).ok_or_else(|| {
            TimestampError::invalid_format("invalid 2-digit second in RFC 3339 timestamp")
        })?;
        if hour > 23 || minute > 59 || raw_second > 60 {
            return Err(TimestampError::invalid_format(
                "time-of-day field out of range in RFC 3339 timestamp",
            ));
        }
        // Clamp valid RFC 3339 leap second `60` onto `59` on the Unix UTC timeline.
        let second = raw_second.min(59);

        let mut pos = 19;
        let mut nanosecond: u32 = 0;
        if bytes[pos] == b'.' {
            pos += 1;
            let frac_start = pos;
            let mut scale: u32 = 100_000_000;
            while pos < bytes.len() && bytes[pos].is_ascii_digit() {
                if pos - frac_start >= 9 {
                    return Err(TimestampError::invalid_format(
                        "fractional seconds must have 1 to 9 digits",
                    ));
                }
                nanosecond += u32::from(bytes[pos] - b'0') * scale;
                scale /= 10;
                pos += 1;
            }
            if pos == frac_start {
                return Err(TimestampError::invalid_format(
                    "decimal point must be followed by 1 to 9 fractional digits",
                ));
            }
        }

        let offset_seconds: i64 = match &bytes[pos..] {
            [b'Z' | b'z'] => 0,
            [sign @ (b'+' | b'-'), h1, h0, b':', m1, m0] => {
                let off_hour = parse_2_digits(*h1, *h0).ok_or_else(|| {
                    TimestampError::invalid_format("invalid UTC offset hour in RFC 3339 timestamp")
                })?;
                let off_min = parse_2_digits(*m1, *m0).ok_or_else(|| {
                    TimestampError::invalid_format(
                        "invalid UTC offset minute in RFC 3339 timestamp",
                    )
                })?;
                if off_hour > 23 || off_min > 59 {
                    return Err(TimestampError::invalid_format(
                        "UTC offset out of range in RFC 3339 timestamp",
                    ));
                }
                let magnitude = i64::from(off_hour) * 3_600 + i64::from(off_min) * 60;
                if *sign == b'-' { -magnitude } else { magnitude }
            }
            _ => {
                return Err(TimestampError::invalid_format(
                    "invalid or missing RFC 3339 UTC designator or numeric offset",
                ));
            }
        };

        let days = days_from_civil(i64::from(year), u32::from(month), u32::from(day));
        if raw_second == 60 {
            let local_minutes = days * 1_440 + i64::from(hour) * 60 + i64::from(minute);
            let utc_minutes = local_minutes - (offset_seconds / 60);
            if utc_minutes.rem_euclid(1_440) != 23 * 60 + 59 {
                return Err(TimestampError::invalid_format(
                    "leap second 60 is only valid at 23:59 UTC",
                ));
            }
        }
        let local_seconds = days * SECONDS_PER_DAY
            + i64::from(hour) * 3_600
            + i64::from(minute) * 60
            + i64::from(second);
        let utc_seconds = local_seconds - offset_seconds;
        if !(MIN_SECOND..=MAX_SECOND).contains(&utc_seconds) {
            return Err(TimestampError::out_of_range());
        }

        Ok(Self {
            second: utc_seconds,
            nanosecond,
        })
    }
}

impl Serialize for Timestamp {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut buf = [0u8; 30];
        serializer.serialize_str(self.format_rfc3339(&mut buf))
    }
}

impl<'de> Deserialize<'de> for Timestamp {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct TimestampVisitor;

        impl de::Visitor<'_> for TimestampVisitor {
            type Value = Timestamp;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("an RFC 3339 timestamp string")
            }

            fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
                v.parse().map_err(E::custom)
            }
        }

        deserializer.deserialize_str(TimestampVisitor)
    }
}
