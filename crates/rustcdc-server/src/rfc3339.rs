//! RFC 3339 renderings of a [`Timestamp`] that every admin surface emits.
//!
//! These strings are wire format, and two of them are signed: the audit chain hashes
//! [`millis_z`], and a token manifest's signature covers [`auto_si_offset`]. jiff's own
//! `Display` prints the shortest fraction (`.1Z`), so the digit count is chosen here, in
//! one place, rather than left to whichever printer a call site reaches for.
//!
//! The fraction has 0, 3, 6 or 9 digits — the fewest of those that hold the value without
//! loss — and is always computed in UTC, so a pre-1970 instant prints the same fraction a
//! post-1970 one does.

use jiff::Timestamp;
use jiff::tz::{Offset, TimeZone};

fn auto_si_precision(ts: Timestamp) -> usize {
    let nanos = TimeZone::UTC.to_datetime(ts).subsec_nanosecond();
    if nanos == 0 {
        0
    } else if nanos % 1_000_000 == 0 {
        3
    } else if nanos % 1_000 == 0 {
        6
    } else {
        9
    }
}

/// `2026-11-30T12:24:56.120Z`: the admin API's JSON timestamps.
pub fn auto_si_z(ts: Timestamp) -> String {
    let precision = auto_si_precision(ts);
    format!("{ts:.precision$}")
}

/// `2026-11-30T12:24:56.120+00:00`: CloudEvents `time`, the token-manifest signing
/// payload and the state-migration report.
pub fn auto_si_offset(ts: Timestamp) -> String {
    let precision = auto_si_precision(ts);
    format!("{:.precision$}", ts.display_with_offset(Offset::UTC))
}

/// `2026-11-30T12:24:56.120Z`, always three digits, truncated: the audit chain's
/// canonical form.
pub fn millis_z(ts: Timestamp) -> String {
    format!("{ts:.3}")
}

/// `#[serde(with = "crate::rfc3339::serde_auto_si")]`: writes [`auto_si_z`], reads any
/// RFC 3339 timestamp with an offset (`Z`, `+02:00`, `-05:30`), normalised to UTC.
pub mod serde_auto_si {
    use jiff::Timestamp;
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(ts: &Timestamp, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&super::auto_si_z(*ts))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Timestamp, D::Error> {
        Timestamp::deserialize(deserializer)
    }

    /// The same, for `Option<Timestamp>`; `null` is `None`.
    pub mod option {
        use jiff::Timestamp;
        use serde::{Deserialize, Deserializer, Serializer};

        pub fn serialize<S: Serializer>(
            ts: &Option<Timestamp>,
            serializer: S,
        ) -> Result<S::Ok, S::Error> {
            match ts {
                Some(ts) => serializer.serialize_some(&super::super::auto_si_z(*ts)),
                None => serializer.serialize_none(),
            }
        }

        pub fn deserialize<'de, D: Deserializer<'de>>(
            deserializer: D,
        ) -> Result<Option<Timestamp>, D::Error> {
            Option::<Timestamp>::deserialize(deserializer)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(nanos: i128) -> Timestamp {
        Timestamp::from_nanosecond(nanos).unwrap()
    }

    // Expected strings are what chrono 0.4.45 produced for the same instants
    // (`Serialize`, `to_rfc3339()`, `to_rfc3339_opts(SecondsFormat::Millis, true)`).
    #[test]
    fn renderings_match_the_format_chrono_put_on_the_wire() {
        let base = 1_764_505_496_i128 * 1_000_000_000;
        let cases = [
            (
                0,
                "2025-11-30T12:24:56Z",
                "2025-11-30T12:24:56+00:00",
                "2025-11-30T12:24:56.000Z",
            ),
            (
                120_000_000,
                "2025-11-30T12:24:56.120Z",
                "2025-11-30T12:24:56.120+00:00",
                "2025-11-30T12:24:56.120Z",
            ),
            (
                123_400_000,
                "2025-11-30T12:24:56.123400Z",
                "2025-11-30T12:24:56.123400+00:00",
                "2025-11-30T12:24:56.123Z",
            ),
            (
                123_456_700,
                "2025-11-30T12:24:56.123456700Z",
                "2025-11-30T12:24:56.123456700+00:00",
                "2025-11-30T12:24:56.123Z",
            ),
            (
                1,
                "2025-11-30T12:24:56.000000001Z",
                "2025-11-30T12:24:56.000000001+00:00",
                "2025-11-30T12:24:56.000Z",
            ),
        ];
        for (nanos, z, offset, millis) in cases {
            let ts = at(base + nanos);
            assert_eq!(auto_si_z(ts), z);
            assert_eq!(auto_si_offset(ts), offset);
            assert_eq!(millis_z(ts), millis);
        }
        // Before the epoch, jiff's own sub-second component is negative; the fraction
        // printed must still be the civil one.
        let ts = at(-1_000_000_000 + 100_000_000);
        assert_eq!(auto_si_z(ts), "1969-12-31T23:59:59.100Z");
    }
}
