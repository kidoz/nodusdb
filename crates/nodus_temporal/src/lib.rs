//! UTC metadata instants and PostgreSQL time-of-day formatting.
//! Storage commit timestamps and the transaction HLC remain integer clocks.
//! SQL dates, intervals and infinities retain the executor's wider domain.

use chrono::{DateTime, Datelike, Utc};
use jiff::Timestamp;
pub use jiff::civil::Time;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::cmp::Ordering;

/// An absolute metadata timestamp. JSON retains the original UTC `Z` suffix
/// and zero, three, six or nine fractional digits, including before 1970.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct UtcTimestamp(Repr);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Repr {
    Instant(Timestamp),
    // A previous writer could represent leap seconds and years outside
    // Jiff's range. Preserve those values exactly on reserialization.
    Legacy(DateTime<Utc>),
}

impl UtcTimestamp {
    /// Samples the system clock. Replicated catalog changes use the supplied
    /// mutation time instead of sampling this clock on each node.
    pub fn now() -> Self {
        Self(Repr::Instant(Timestamp::now()))
    }

    /// Parse an ISO instant. A bare date or local timestamp uses UTC.
    pub fn parse_utc(input: &str) -> Option<Self> {
        let input = input.trim();
        if let Ok(ts) = input.parse::<Timestamp>() {
            return Some(Self(Repr::Instant(ts)));
        }
        let local = input.parse::<jiff::civil::DateTime>().ok().or_else(|| {
            input
                .parse::<jiff::civil::Date>()
                .ok()
                .map(|date| date.at(0, 0, 0, 0))
        })?;
        Some(Self(Repr::Instant(
            jiff::tz::Offset::UTC.to_timestamp(local).ok()?,
        )))
    }

    /// Converts the physical timestamp carried by a catalog mutation.
    pub fn from_timestamp_micros(micros: i64) -> Option<Self> {
        DateTime::from_timestamp_micros(micros).map(Self::from)
    }

    fn parts(self) -> (i64, u32) {
        match self.0 {
            Repr::Instant(ts) => {
                let ns = ts.as_nanosecond();
                (
                    ns.div_euclid(1_000_000_000) as i64,
                    ns.rem_euclid(1_000_000_000) as u32,
                )
            }
            Repr::Legacy(ts) => (ts.timestamp(), ts.timestamp_subsec_nanos()),
        }
    }
}

impl Ord for UtcTimestamp {
    fn cmp(&self, other: &Self) -> Ordering {
        match (self.0, other.0) {
            (Repr::Instant(a), Repr::Instant(b)) => a.cmp(&b),
            _ => self.parts().cmp(&other.parts()),
        }
    }
}

impl PartialOrd for UtcTimestamp {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl From<DateTime<Utc>> for UtcTimestamp {
    fn from(value: DateTime<Utc>) -> Self {
        let nanos = value.timestamp_subsec_nanos();
        // Negative years have different padding in the two RFC 3339 printers.
        if value.year() >= 0
            && nanos < 1_000_000_000
            && let Ok(ts) = Timestamp::new(value.timestamp(), nanos as i32)
        {
            return Self(Repr::Instant(ts));
        }
        Self(Repr::Legacy(value))
    }
}

fn precision(nanos: u32) -> usize {
    if nanos == 0 {
        0
    } else if nanos.is_multiple_of(1_000_000) {
        3
    } else if nanos.is_multiple_of(1_000) {
        6
    } else {
        9
    }
}

impl Serialize for UtcTimestamp {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.0 {
            Repr::Instant(ts) => {
                let digits = precision(self.parts().1);
                serializer.collect_str(&format_args!("{ts:.digits$}"))
            }
            Repr::Legacy(ts) => ts.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for UtcTimestamp {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        // Keep the exact legacy input grammar, including offset normalization.
        DateTime::<Utc>::deserialize(deserializer).map(Self::from)
    }
}

/// Render a binary TIME parameter with the same fractional precision as
/// stored SQL values. Scalar parameters and nullable arrays share this path.
pub fn format_time(time: Time) -> String {
    let digits = precision(time.subsec_nanosecond() as u32);
    format!("{time:.digits$}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn old_and_new_utc_records_round_trip_byte_for_byte() {
        for raw in [
            "1970-01-01T00:00:00Z",
            "1969-12-31T23:59:59.100Z",
            "2025-01-01T12:34:56.123400Z",
            "2000-02-29T23:59:59.000000010Z",
            "2000-01-01T01:00:00+01:00",
            "2016-12-31T23:59:60Z",
            "+010000-01-01T00:00:00Z",
            "-0001-01-01T00:00:00Z",
        ] {
            let old: DateTime<Utc> = raw.parse().unwrap();
            let bytes = serde_json::to_vec(&old).unwrap();
            let new: UtcTimestamp = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(serde_json::to_vec(&new).unwrap(), bytes, "{raw}");
            assert_eq!(new, UtcTimestamp::from(old));
        }
    }

    #[test]
    fn catalog_micros_sort_across_epoch_and_legacy_range() {
        let times = [-1, 0, 1, 253402300800000000].map(|us| {
            let at = UtcTimestamp::from_timestamp_micros(us).unwrap();
            let bytes = serde_json::to_vec(&at).unwrap();
            assert_eq!(
                serde_json::from_slice::<DateTime<Utc>>(&bytes)
                    .unwrap()
                    .timestamp_micros(),
                us
            );
            at
        });
        assert!(times.is_sorted());
        assert!(UtcTimestamp::from_timestamp_micros(i64::MAX).is_none());
    }

    #[test]
    fn wire_time_preserves_fractional_digits() {
        for text in [
            "00:00:00",
            "10:20:30.100",
            "23:59:59.123400",
            "00:00:00.000001",
        ] {
            assert_eq!(format_time(text.parse().unwrap()), text);
        }
    }
}
